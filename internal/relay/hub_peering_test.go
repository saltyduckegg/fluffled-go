package relay

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"strings"
	"sync"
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

const testCluster = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

// identityStatusHandler is a /status endpoint with the identity fields a hub
// reads when it builds a pool.
func identityStatusHandler(id, role, key string, pct, headroom float64, draining func() bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":         id,
			"role":       role,
			"key":        key,
			"ok":         true,
			"draining":   draining != nil && draining(),
			"headroom":   headroom,
			"serveLocal": true,
			"windows": map[string]any{
				"monthly": map[string]any{
					"percent":  int(pct * 100),
					"resetsAt": time.Now().Add(8 * 24 * time.Hour),
				},
			},
		})
	})
}

type hubRig struct {
	t    *testing.T
	id   string
	up   *upstream
	edge *edge.Edge
	hub  *Hub
	addr string
	fp   string
	ln   net.Listener
}

func newHubRig(t *testing.T, id string, pct, headroom float64, peers []config.Peer, compactor *compact.Manager) *hubRig {
	t.Helper()
	return newHubRigWithUpstream(t, id, pct, headroom, peers, compactor, newUpstream(http.StatusOK))
}

func newHubRigWithUpstream(t *testing.T, id string, pct, headroom float64, peers []config.Peer, compactor *compact.Manager, up *upstream) *hubRig {
	t.Helper()
	e := newEdge(t, id, up.srv.URL)
	hub := NewHub(e, peers, 0.15, hubStatus(pct, headroom), 0.90, compactor)
	hub.Rnd = func() float64 { return 0 } // deterministic placements in tests
	hub.ID = id
	hub.KeyID = id
	hub.ClusterID = testCluster
	hub.SaltFP = SaltFingerprint(testSalt + ":" + id)
	hub.Status = hub.StatusHandler(identityStatusHandler(id, config.KindHub, id, pct, headroom, hub.Draining))

	dir := t.TempDir()
	cert, err := tlsutil.LoadOrCreate(dir+"/cert.pem", dir+"/key.pem")
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	r := &hubRig{t: t, id: id, up: up, edge: e, hub: hub, addr: ln.Addr().String(), fp: tlsutil.Fingerprint(cert), ln: ln}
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
	t.Cleanup(func() {
		_ = ln.Close()
		up.srv.Close()
	})
	return r
}

// newTwoHubs starts hub B (accepter) and hub A (dialer) and joins their link.
func newTwoHubs(t *testing.T, peersA, peersB []config.Peer, compA, compB *compact.Manager, pctA, pctB float64) (*hubRig, *hubRig) {
	t.Helper()
	return newTwoHubsWithUpstreamA(t, peersA, peersB, compA, compB, pctA, pctB, newUpstream(http.StatusOK))
}

func newTwoHubsWithUpstreamA(t *testing.T, peersA, peersB []config.Peer, compA, compB *compact.Manager, pctA, pctB float64, upA *upstream) (*hubRig, *hubRig) {
	t.Helper()
	bPeers := append([]config.Peer{}, peersB...)
	bPeers = append(bPeers, config.Peer{ID: "hub-a", Kind: config.KindHub, Token: "ab-token"})
	b := newHubRig(t, "hub-b", pctB, 0.90, bPeers, compB)

	aPeers := append([]config.Peer{}, peersA...)
	aPeers = append(aPeers, config.Peer{ID: "hub-b", Kind: config.KindHub, Addr: b.addr, Fingerprint: b.fp, Token: "ab-token"})
	a := newHubRigWithUpstream(t, "hub-a", pctA, 0.90, aPeers, compA, upA)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := a.hub.DialPeer(ctx, config.Peer{ID: "hub-b", Kind: config.KindHub, Addr: b.addr, Fingerprint: b.fp, Token: "ab-token"})
	if err != nil {
		t.Fatalf("dial hub peer: %v", err)
	}
	go func() { _ = a.hub.ServeSession(sess) }()
	eventually(t, func() bool {
		a.hub.mu.Lock()
		_, onA := a.hub.links["hub-b"]
		a.hub.mu.Unlock()
		b.hub.mu.Lock()
		_, onB := b.hub.links["hub-a"]
		b.hub.mu.Unlock()
		return onA && onB
	})
	return a, b
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not reached")
}

type hubConn struct {
	rig   *hubRig
	token string
}

type nodeRig struct {
	t        *testing.T
	id       string
	up       *upstream
	edge     *edge.Edge
	router   *NodeRouter
	sessions []*tunnel.Session
}

func newNodeRig(t *testing.T, id string, pct, headroom float64, conns ...hubConn) *nodeRig {
	t.Helper()
	up := newUpstream(http.StatusOK)
	e := newEdge(t, id, up.srv.URL)
	links := make([]*HubLink, 0, len(conns))
	for _, c := range conns {
		links = append(links, &HubLink{ID: c.rig.id, Addr: c.rig.addr, Token: c.token, Fingerprint: c.rig.fp})
	}
	router := NewNodeRouter(id, links, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(pct, headroom), true })
	router.SessionHeader = "X-Opencode-Session"

	mux := http.NewServeMux()
	mux.Handle("/status", identityStatusHandler(id, config.KindNode, id, pct, headroom, nil))
	mux.Handle("/", e)

	n := &nodeRig{t: t, id: id, up: up, edge: e, router: router}
	for _, c := range conns {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		sess, _, err := Join(ctx, c.rig.addr, c.rig.fp, c.rig.id, HelloInfo{
			ID:        id,
			Token:     c.token,
			Role:      config.KindNode,
			KeyID:     id,
			ClusterID: testCluster,
			SaltFP:    SaltFingerprint(testSalt + ":" + id),
		})
		cancel()
		if err != nil {
			t.Fatalf("join %s: %v", c.rig.id, err)
		}
		router.SetLink(c.rig.id, sess, true)
		n.sessions = append(n.sessions, sess)
		go func(s *tunnel.Session) { _ = s.Serve(mux) }(sess)
	}
	e.SetForwarder(router)
	t.Cleanup(func() {
		for _, s := range n.sessions {
			_ = s.Close()
		}
		up.srv.Close()
	})
	return n
}

func (n *nodeRig) do(session, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", session)
	rec := httptest.NewRecorder()
	n.edge.ServeHTTP(rec, req)
	return rec
}

// AC1: every node connects to both hubs and each hub's pool has every node plus
// the peer hub's own key, with no recursive entries.
func TestAllNodesConnectToBothHubsAndPoolsAreFull(t *testing.T) {
	a, b := newTwoHubs(t,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}, {ID: "node-c", Kind: config.KindNode, Token: "nca"}},
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}, {ID: "node-c", Kind: config.KindNode, Token: "ncb"}},
		nil, nil, 0.5, 0.5,
	)
	laptop := newNodeRig(t, "laptop", 0.5, 0.5, hubConn{a, "la"}, hubConn{b, "lb"})
	nodeC := newNodeRig(t, "node-c", 0.5, 0.5, hubConn{a, "nca"}, hubConn{b, "ncb"})
	_ = laptop
	_ = nodeC

	for _, h := range []*hubRig{a, b} {
		rec := httptest.NewRecorder()
		h.hub.pool(rec, httptest.NewRequest(http.MethodGet, "/status?pool=1&source=laptop", nil), "laptop")
		var v struct {
			OK    bool `json:"ok"`
			Nodes []struct {
				ID   string `json:"id"`
				Role string `json:"role"`
			} `json:"nodes"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
			t.Fatalf("%s pool decode: %v (%s)", h.id, err, rec.Body.String())
		}
		got := map[string]bool{}
		for _, n := range v.Nodes {
			got[n.ID] = true
		}
		if !got["hub-a"] || !got["hub-b"] || !got["node-c"] {
			t.Fatalf("%s pool = %v; want hub-a, hub-b, node-c", h.id, got)
		}
		if got["laptop"] {
			t.Fatalf("%s pool = %v; must not include the asking node", h.id, got)
		}

		h.hub.mu.Lock()
		nodes, hubs := 0, 0
		for id, l := range h.hub.links {
			if l.kind == config.KindHub {
				hubs++
			} else {
				nodes++
			}
			_ = id
		}
		h.hub.mu.Unlock()
		if nodes != 2 || hubs != 1 {
			t.Fatalf("%s has %d node links and %d hub links; want 2 and 1", h.id, nodes, hubs)
		}
	}
}

// A new session's owner is a weighted draw over the reachable hubs: pace
// decides the share, and the entry node's own account is not an owner candidate.
func TestNewSessionOwnerIsWeighted(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(5, 0.9), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(95, 0.05), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.5, 0.5), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Cache.Put("hub-a", statusAt(0.05, 0.90))
	r.Cache.Put("hub-b", statusAt(0.50, 0.05))
	i := 0
	r.Rnd = func() float64 {
		i++
		return float64(i%1000) / 1000
	}
	counts := map[string]int{}
	for n := 0; n < 1000; n++ {
		owner, _, _ := r.Target(fmt.Sprintf("s%d", n), fmt.Sprintf("s%d", n), 100, false)
		counts[owner]++
	}
	if counts["hub-a"] < 750 || counts["hub-a"] > 850 {
		t.Fatalf("owner distribution = %v; hub-a should get the pace-weighted majority", counts)
	}
	if counts["hub-b"] < 150 || counts["hub-b"] > 250 {
		t.Fatalf("owner distribution = %v; hub-b should keep its pace share", counts)
	}
	if counts[""] != 0 {
		t.Fatalf("owner distribution = %v; the local account is not in the hub draw", counts)
	}
}

// A client-side compaction keeps the session on the account serving it and
// serves the client's already-compacted body, without a summary call.
func TestCompactionKeepsLocalAndServesCompactedBody(t *testing.T) {
	var calls int32
	comp := countingCompactor(t, &calls)
	a := newHubRig(t, "hub-a", 0.50, 0.90, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
	}, comp)
	laptop := newNodeRig(t, "laptop", 0.05, 0.90, hubConn{a, "la"})

	const session = "ses_local_compaction_0011223344"
	laptop.router.store(session, &sessionRecord{
		OwnerHub: "", ServingKey: "laptop", Served: map[string]string{session: "laptop"},
		ServedOrder: []string{session}, Boot: laptop.router.boot, Epoch: 1, LastSeen: time.Now(),
	})
	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"C1"},{"role":"user","content":"C2"},` +
		`{"role":"user","content":"C3"}]}`

	peer, moved, blocked := laptop.router.Target(session, session, len(body)/4, false)
	if peer != "" || moved || blocked {
		t.Fatalf("Target = %q moved=%v blocked=%v; want the local account", peer, moved, blocked)
	}

	rec := laptop.do(session, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %q; want the local account to serve", rec.Code, rec.Body.String())
	}
	select {
	case got := <-laptop.up.bodies:
		if string(got) != body {
			t.Fatalf("local upstream body = %q; want the client's compacted body", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the local upstream did not serve the request")
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor calls = %d; a compaction must not summarize", got)
	}
	select {
	case got := <-a.up.bodies:
		t.Fatalf("hub upstream served %q; the session stayed local", got)
	default:
	}
	if rec, _ := laptop.router.snapshot(session); rec.OwnerHub != "" || rec.Epoch != 1 || rec.moved(session) {
		t.Fatalf("record = %+v; the session moved off the local account", rec)
	}
}

// A client-side compaction does not move a session to a remote account, even
// when the local account is behind on pace.
func TestCompactionKeepsTheSessionOnItsAccount(t *testing.T) {
	var calls int32
	comp := countingCompactor(t, &calls)
	a := newHubRig(t, "hub-a", 0.50, 0.90, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
		{ID: "node-c", Kind: config.KindNode, Token: "nca"},
	}, comp)
	laptop := newNodeRig(t, "laptop", 0.85, 0.50, hubConn{a, "la"})
	laptop.router.Rnd = func() float64 { return 0.5 }
	nodeC := newNodeRig(t, "node-c", 0.10, 0.90, hubConn{a, "nca"})

	const session = "ses_remote_compaction_0011223344"
	laptop.router.store(session, &sessionRecord{
		OwnerHub: "", ServingKey: "laptop", Served: map[string]string{session: "laptop"},
		ServedOrder: []string{session}, Boot: laptop.router.boot, Epoch: 1, LastSeen: time.Now(),
	})
	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"tail-1"},` +
		`{"role":"user","content":"tail-2"}]}`

	rec := laptop.do(session, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %q; want the local session to serve", rec.Code, rec.Body.String())
	}
	select {
	case got := <-laptop.up.bodies:
		if string(got) != body {
			t.Fatalf("local upstream body = %q; want the full conversation", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the local upstream did not serve the compaction")
	}
	select {
	case got := <-nodeC.up.bodies:
		t.Fatalf("remote upstream served %q; the session must stay local", got)
	default:
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor calls = %d; a compaction must not summarize", got)
	}
	if rec, _ := laptop.router.snapshot(session); rec.OwnerHub != "" || rec.Epoch != 1 || rec.moved(session) {
		t.Fatalf("record = %+v; want the session left on its local account", rec)
	}
}

// AC2: the owner places by pace. An A-owned request goes to B's key when B has
// the most deadline pressure.
func TestOwnerPlacesByPaceOnPeerHubKey(t *testing.T) {
	a, b := newTwoHubs(t,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}},
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}},
		nil, nil, 0.99, 0.01,
	)
	laptop := newNodeRig(t, "laptop", 0.5, 0.5, hubConn{a, "la"}, hubConn{b, "lb"})
	laptop.router.Rnd = func() float64 { return 0.999999 } // owner A
	rec := laptop.do("s1", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	select {
	case got := <-b.up.auth:
		if got != "Bearer hub-b-key" {
			t.Fatalf("B upstream saw %q; want B's key", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("B upstream was not called")
	}
	select {
	case got := <-a.up.auth:
		t.Fatalf("A upstream was called (%q); the request should have gone to B", got)
	default:
	}
}

// AC3: owner failure fails over, the epoch advances, and the old hub never
// reclaims an existing session.
func TestNodeRouterFailsOverAndNeverReclaims(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }

	owner, _, _ := r.Target("s1", "s1", 100, false)
	if owner != "hub-a" {
		t.Fatalf("first owner = %q; want hub-a", owner)
	}
	r.update("s1", func(rec *sessionRecord) {
		rec.ServingKey = "node-c"
		rec.Served = map[string]string{"s1": "node-c"}
	})
	r.SetLinkHealthy("hub-a", false)
	owner, _, _ = r.Target("s1", "s1", 100, false)
	if owner != "hub-b" {
		t.Fatalf("failover owner = %q; want hub-b", owner)
	}
	rec := r.record("s1")
	if rec.Epoch != 2 || rec.HomeHub != "hub-b" {
		t.Fatalf("record after failover = %+v; want epoch 2 and a first placement home", rec)
	}
	if rec.moved("s1") {
		t.Fatal("a conversation served by a live node key was marked moved")
	}
	if rec.ServingKey != "node-c" {
		t.Fatalf("serving-key hint lost: %q", rec.ServingKey)
	}

	// A comes back but does not reclaim the session.
	r.SetLinkHealthy("hub-a", true)
	owner, _, _ = r.Target("s1", "s1", 100, false)
	if owner != "hub-b" {
		t.Fatalf("owner after A recovered = %q; want hub-b", owner)
	}

	// A new session may pick A again.
	owner, _, _ = r.Target("s2", "s2", 100, false)
	if owner != "hub-a" {
		t.Fatalf("new session owner = %q; want hub-a", owner)
	}
}

// AC4: a request for the wrong owner is refused, writes no affinity, and never
// reaches the upstream.
func TestWrongOwnerIsRejected(t *testing.T) {
	a := newHubRig(t, "hub-a", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}}, nil)
	sess := startHubSession(t, a.hub, "laptop", "la", http.NotFoundHandler())
	defer sess.Close()

	req, _ := http.NewRequest(http.MethodPost, "http://hub-a/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("status = %d; want 409", resp.StatusCode)
	}
	select {
	case got := <-a.up.auth:
		t.Fatalf("upstream was called (%q) for a wrong-owner request", got)
	default:
	}
	a.hub.mu.Lock()
	_, known := a.hub.affinity["s1"]
	a.hub.mu.Unlock()
	if known {
		t.Fatal("a wrong-owner request wrote affinity")
	}
}

// AC5: a hub-peer egress is terminal. B serves with its own key even though it
// could route to a busier node, and a second hop is refused.
func TestHubLinkIsTerminalAndHopGuard(t *testing.T) {
	a, b := newTwoHubs(t,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}},
		[]config.Peer{
			{ID: "laptop", Kind: config.KindNode, Token: "lb"},
			{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
		},
		nil, nil, 0.99, 0.01,
	)
	// A busier node at B: a routing hub would pick it, a terminal hub must not.
	nodeC := newNodeRig(t, "node-c", 0.01, 0.99, hubConn{b, "ncb"})
	_ = nodeC
	laptop := newNodeRig(t, "laptop", 0.99, 0.01, hubConn{a, "la"})
	laptop.router.Rnd = func() float64 { return 0 } // A owns the session
	rec := laptop.do("s1", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := <-b.up.auth; got != "Bearer hub-b-key" {
		t.Fatalf("B served with %q; want B's own key", got)
	}
	select {
	case got := <-nodeC.up.auth:
		t.Fatalf("B routed to node-c (%q); hub-peer egress must be terminal", got)
	default:
	}

	// Hop=2 is refused on the receiving hub.
	a.hub.mu.Lock()
	l := a.hub.links["hub-b"]
	a.hub.mu.Unlock()
	if l == nil {
		t.Fatal("A has no link to B")
	}
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set(edge.HeaderHop, "2")
	resp, err := l.tr.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusLoopDetected {
		t.Fatalf("hop 2 status = %d; want 508", resp.StatusCode)
	}

	// A forged sender id is refused; the authenticated hub id is accepted.
	forged, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(`{}`))
	forged.Header.Set(edge.HeaderHop, "1")
	forged.Header.Set(edge.HeaderFrom, "hub-forged")
	forgedResp, err := l.tr.RoundTrip(forged)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, forgedResp.Body)
	_ = forgedResp.Body.Close()
	if forgedResp.StatusCode != http.StatusForbidden {
		t.Fatalf("forged From status = %d; want 403", forgedResp.StatusCode)
	}

	valid, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(`{}`))
	valid.Header.Set(edge.HeaderHop, "1")
	valid.Header.Set(edge.HeaderFrom, "hub-a")
	validResp, err := l.tr.RoundTrip(valid)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, validResp.Body)
	_ = validResp.Body.Close()
	if validResp.StatusCode != http.StatusOK {
		t.Fatalf("valid From status = %d; want 200", validResp.StatusCode)
	}
}

// AC6: a session already served by a live node key moves with that key, with no
// compaction and the full body.
func TestFailoverKeepsSameNodeKeyWithoutCompaction(t *testing.T) {
	var compactCalls int32
	comp := countingCompactor(t, &compactCalls)
	b := newHubRig(t, "hub-b", 0.2, 0.8, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, comp)
	laptopSess := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptopSess.Close()
	nodeCUp := newUpstream(http.StatusOK)
	defer nodeCUp.srv.Close()
	nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.2, 0.8, nil))
	nodeCMux.Handle("/", nodeCEdge)
	nodeCSess := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeCSess.Close()

	body := `{"model":"m","messages":[{"role":"user","content":"FULL-PREFIX"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-a")
	req.Header.Set(edge.HeaderServedBy, "node-c")
	resp, err := laptopSess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if got := <-nodeCUp.auth; got != "Bearer node-c-key" {
		t.Fatalf("node-c upstream saw %q", got)
	}
	if got := string(<-nodeCUp.bodies); got != body {
		t.Fatalf("node-c body = %q; want the full body (no summary)", got)
	}
	if got := atomic.LoadInt32(&compactCalls); got != 0 {
		t.Fatalf("compactor called %d times; same-node failover must not compact", got)
	}
}

// AC7: a session served by the dead hub's key is summarized before another
// account sees it; with no compactor it is refused with 503.
func TestFailoverDeadHubKeySummarizesOr503(t *testing.T) {
	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},` +
		`{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},` +
		`{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},` +
		`{"role":"user","content":"tail-2"}]}`

	// With a compactor: one summary, no original prefix.
	var calls int32
	b := newHubRig(t, "hub-b", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-a")
	req.Header.Set(edge.HeaderServedBy, "hub-a")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, readAll(resp))
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor called %d times; want 1", got)
	}
	if got := string(<-b.up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("B upstream body = %q; want a summary without the original prefix", got)
	}

	// With no compactor: 503 and no upstream call.
	c := newHubRig(t, "hub-c", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lc"}}, nil)
	laptopC := startHubSession(t, c.hub, "laptop", "lc", http.NotFoundHandler())
	defer laptopC.Close()
	req, _ = http.NewRequest(http.MethodPost, "http://hub-c/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-c")
	req.Header.Set(edge.HeaderHome, "hub-a")
	req.Header.Set(edge.HeaderServedBy, "hub-a")
	resp, err = laptopC.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("no-compactor status = %d; want 503", resp.StatusCode)
	}
	select {
	case got := <-c.up.auth:
		t.Fatalf("upstream was called (%q) when compaction was unavailable", got)
	default:
	}
}

// AC8: after a hub restart, the node's serving hint lets the hub continue on
// the same account without compaction.
func TestServedByHintSurvivesHubRestart(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	body := `{"model":"m","messages":[{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},{"role":"user","content":"d"},{"role":"user","content":"e"},{"role":"user","content":"f"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	req.Header.Set(edge.HeaderServedBy, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if got := string(<-b.up.bodies); got != body {
		t.Fatalf("B body = %q; want the full body", got)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times; a restart with a self hint must not compact", got)
	}
}

// AC11: identity is unique. A wrong token, a different cluster, a reused
// key_id and a reused salt are refused at hello.
func TestIdentityUniquenessAtHello(t *testing.T) {
	h := newHubRig(t, "hub-a", 0.2, 0.8, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
		{ID: "node-c", Kind: config.KindNode, Token: "nca"},
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	join := func(id, token string, info HelloInfo) (*tunnel.Session, error) {
		info.ID, info.Token = id, token
		s, _, err := Join(ctx, h.addr, h.fp, h.id, info)
		return s, err
	}

	first, err := join("laptop", "la", HelloInfo{ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop"})
	if err != nil {
		t.Fatalf("valid legacy-compatible join failed: %v", err)
	}
	defer first.Close()

	if _, err := join("node-c", "wrong", HelloInfo{ID: "node-c", Role: config.KindNode}); err == nil {
		t.Fatal("a wrong token was accepted")
	}
	if _, err := join("node-c", "nca", HelloInfo{ID: "node-c", Role: config.KindNode, KeyID: "node-c", ClusterID: "ff", SaltFP: "salt-c"}); err == nil {
		t.Fatal("a different cluster_id was accepted")
	}
	if _, err := join("node-c", "nca", HelloInfo{ID: "node-c", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-c"}); err == nil {
		t.Fatal("a reused key_id was accepted")
	}
	if _, err := join("node-c", "nca", HelloInfo{ID: "node-c", Role: config.KindNode, KeyID: "node-c", ClusterID: testCluster, SaltFP: "salt-laptop"}); err == nil {
		t.Fatal("a reused session salt was accepted")
	}
	if _, err := join("node-c", "nca", HelloInfo{ID: "node-c", Role: config.KindNode, KeyID: "hub-a", ClusterID: testCluster, SaltFP: "salt-c"}); err == nil {
		t.Fatal("the hub's own key_id was accepted as a peer key_id")
	}
	if _, err := join("node-c", "nca", HelloInfo{ID: "node-c", Role: config.KindNode, KeyID: "node-c", ClusterID: testCluster, SaltFP: h.hub.SaltFP}); err == nil {
		t.Fatal("the hub's own session salt was accepted as a peer salt")
	}
}

// AC12: a draining hub refuses new sessions but keeps serving existing ones,
// and a node skips a draining hub for a new owner.
func TestDrainMovesNewSessions(t *testing.T) {
	h := newHubRig(t, "hub-a", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}}, nil)
	laptop := startHubSession(t, h.hub, "laptop", "la", http.NotFoundHandler())
	defer laptop.Close()

	h.hub.SetDraining(true)
	req, _ := http.NewRequest(http.MethodPost, "http://hub-a/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "new")
	req.Header.Set(edge.HeaderOwner, "hub-a")
	req.Header.Set(edge.HeaderHome, "hub-a")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("draining new-session status = %d; want 503", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("draining response has no Retry-After")
	}

	// An existing session continues on the draining hub.
	h.hub.mu.Lock()
	h.hub.affinity["existing"] = ""
	h.hub.mu.Unlock()
	req, _ = http.NewRequest(http.MethodPost, "http://hub-a/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "existing")
	req.Header.Set(edge.HeaderOwner, "hub-a")
	req.Header.Set(edge.HeaderHome, "hub-a")
	resp, err = laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("existing-session status = %d; want 200 (body %s)", resp.StatusCode, readAll(resp))
	}

	// A node's new owner choice skips a draining hub.
	linkA := &HubLink{ID: "hub-a", Healthy: true, Draining: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	if owner, _, _ := r.Target("fresh", "fresh", 100, false); owner != "hub-b" {
		t.Fatalf("new owner = %q; want hub-b while hub-a drains", owner)
	}
}

// AC13: a legacy hello without role/key/cluster is still accepted as a node.
func TestLegacyHelloIsAccepted(t *testing.T) {
	h := newHubRig(t, "hub-a", 0.2, 0.8, []config.Peer{{ID: "laptop", Token: "la"}}, nil)
	h.hub.mu.Lock()
	h.hub.cached["laptop"] = statusEntry{s: statusAt(0.95, 0.05), at: time.Now()}
	h.hub.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sess, _, err := Join(ctx, h.addr, h.fp, h.id, HelloInfo{ID: "laptop", Token: "la"})
	if err != nil {
		t.Fatalf("legacy hello: %v", err)
	}
	defer sess.Close()
	req, _ := http.NewRequest(http.MethodPost, "http://hub-a/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "legacy")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("legacy session status = %d", resp.StatusCode)
	}
}

// countingCompactor returns a manager backed by a fake MiniMax that counts
// summarization work.
func countingCompactor(t *testing.T, calls *int32) *compact.Manager {
	t.Helper()
	return countingCompactorWith(t, calls, compact.Config{KeepRecent: 2})
}

func countingCompactorWith(t *testing.T, calls *int32, cfg compact.Config) *compact.Manager {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(calls, 1)
			fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"content":"THE SUMMARY"}}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return compact.NewManager(cfg, []compact.Provider{{
		Name:           "p1",
		Client:         compact.NewClient(srv.URL, "k", "m"),
		QuotaFloor:     0.2,
		MaxInputTokens: 1_000_000,
	}}, nil)
}

// fakeCompactProvider is a MiniMax-shaped summariser whose quota percentage
// and summary outcome a chain test can choose.
func fakeCompactProvider(t *testing.T, percent int, fail bool, quotaCalls, summaryCalls *int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			atomic.AddInt32(quotaCalls, 1)
			fmt.Fprintf(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":%d}]}`, percent)
		case "/chat/completions":
			n := atomic.AddInt32(summaryCalls, 1)
			if fail {
				http.Error(w, "boom", http.StatusInternalServerError)
				return
			}
			fmt.Fprintf(w, `{"choices":[{"finish_reason":"stop","message":{"content":"THE SUMMARY %d"}}]}`, n)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// AC5: all providers fail and the fallback is disabled, so a moved takeover is
// refused with 503 and the destination account is never contacted.
func TestHubRefusesMovedWhenChainAndFallbackFail(t *testing.T) {
	var quotaCalls, summaryCalls int32
	srv := fakeCompactProvider(t, 90, true, &quotaCalls, &summaryCalls)
	comp := compact.NewManager(compact.Config{KeepRecent: 2}, []compact.Provider{{
		Name:           "p1",
		Client:         compact.NewClient(srv.URL, "k", "m"),
		QuotaFloor:     0.2,
		MaxInputTokens: 1_000_000,
	}}, nil)

	b := newHubRig(t, "hub-b", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, comp)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},` +
		`{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},` +
		`{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},` +
		`{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-a")
	req.Header.Set(edge.HeaderServedBy, "hub-a")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", resp.StatusCode)
	}
	if got := resp.Header.Get(edge.HeaderCompactionUnavailable); got != "1" {
		t.Fatalf("compaction marker = %q; want 1", got)
	}
	select {
	case got := <-b.up.auth:
		t.Fatalf("destination upstream was called (%q) after a failed chain", got)
	default:
	}
	select {
	case got := <-b.up.bodies:
		t.Fatalf("destination saw a body after a failed chain: %s", got)
	default:
	}
	st := comp.Status()
	if st.LastProvider != "" || st.Fallback || st.LastError == "" {
		t.Fatalf("status = %+v", st)
	}
}

// AC12: a takeover of a dead hub key demotes past a low-quota provider and
// reaches the destination with a summary.
func TestFailoverDeadHubKeyUsesSecondProvider(t *testing.T) {
	var p1Quota, p1Sum, p2Quota, p2Sum int32
	p1 := fakeCompactProvider(t, 10, false, &p1Quota, &p1Sum)
	p2 := fakeCompactProvider(t, 90, false, &p2Quota, &p2Sum)
	comp := compact.NewManager(compact.Config{KeepRecent: 2}, []compact.Provider{
		{Name: "p1", Client: compact.NewClient(p1.URL, "k", "m"), QuotaFloor: 0.2, MaxInputTokens: 1_000_000},
		{Name: "p2", Client: compact.NewClient(p2.URL, "k", "m"), QuotaFloor: 0.2, MaxInputTokens: 1_000_000},
	}, nil)

	b := newHubRig(t, "hub-b", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, comp)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},` +
		`{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},` +
		`{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},` +
		`{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-a")
	req.Header.Set(edge.HeaderServedBy, "hub-a")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, readAll(resp))
	}
	if got := atomic.LoadInt32(&p1Sum); got != 0 {
		t.Fatalf("p1 summaries = %d; a low-quota provider must not be called", got)
	}
	if got := atomic.LoadInt32(&p2Sum); got != 1 {
		t.Fatalf("p2 summaries = %d; want 1", got)
	}
	if got := string(<-b.up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("destination body = %q; want a summary without the prefix", got)
	}
	if st := comp.Status(); st.LastProvider != "p2" || st.Fallback {
		t.Fatalf("status = %+v", st)
	}
}

// AC12: when every provider fails, the takeover uses the hub's Go fallback and
// the destination still gets a summary.
func TestFailoverDeadHubKeyUsesGoFallback(t *testing.T) {
	var quotaCalls, summaryCalls int32
	provider := fakeCompactProvider(t, 90, true, &quotaCalls, &summaryCalls)

	var (
		mu       sync.Mutex
		goBodies []string
	)
	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		goBodies = append(goBodies, string(body))
		mu.Unlock()
		fmt.Fprint(w, `{"choices":[{"message":{"content":"GO TAKEOVER SUMMARY"}}]}`)
	}))
	defer fallbackSrv.Close()

	fb := compact.NewFallback(fallbackSrv.URL, "", "hy4-flash", "Authorization", "Bearer go", "", nil, 500_000)
	comp := compact.NewManager(compact.Config{KeepRecent: 2}, []compact.Provider{{
		Name:           "p1",
		Client:         compact.NewClient(provider.URL, "k", "m"),
		QuotaFloor:     0.2,
		MaxInputTokens: 1_000_000,
	}}, fb)

	b := newHubRig(t, "hub-b", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, comp)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},` +
		`{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},` +
		`{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},` +
		`{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-a")
	req.Header.Set(edge.HeaderServedBy, "hub-a")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.StatusCode, readAll(resp))
	}
	if got := string(<-b.up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "GO TAKEOVER SUMMARY") {
		t.Fatalf("destination body = %q; want the fallback summary", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(goBodies) != 1 || !strings.Contains(goBodies[0], "PREFIX-1") {
		t.Fatalf("Go fallback bodies = %v; want the original prefix", goBodies)
	}
	if st := comp.Status(); st.LastProvider != "go:hy4-flash" || !st.Fallback {
		t.Fatalf("status = %+v", st)
	}
}

// AC12: a draining hub's 503 is retried on the other hub without turning a
// brand-new session into a moved one (no prefix summary, Home is the new hub).
func TestDraining503RetriesAsFirstPlacement(t *testing.T) {
	var gotHome, gotServedBy, gotMoved string
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		markWrote(req)
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header: http.Header{
				"Retry-After":        []string{"30"},
				edge.HeaderNotServed: []string{"1"},
			},
			Body: io.NopCloser(strings.NewReader("draining")),
		}, nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotHome = req.Header.Get(edge.HeaderHome)
		gotServedBy = req.Header.Get(edge.HeaderServedBy)
		gotMoved = req.Header.Get(edge.HeaderMoved)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }

	owner, _, _ := r.Target("s1", "s1", 100, false)
	if owner != "hub-a" {
		t.Fatalf("owner = %q; want hub-a", owner)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want the retry to succeed", rec.Code)
	}
	if gotHome != "" {
		t.Fatalf("retry Home = %q; want none for a first placement", gotHome)
	}
	if gotServedBy != "" || gotMoved != "" {
		t.Fatalf("retry carried Served-By=%q Moved=%q; want neither", gotServedBy, gotMoved)
	}
	if rec, _ := r.snapshot("s1"); rec.Sent["s1"] {
		t.Fatal("a not-served refusal marked the conversation sent")
	}
}

// Finding A-C1: a known affinity whose old account is gone must not re-place
// the raw prefix on a different live account.
func TestKnownAffinityReplacementSummarizes(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.95, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
		{ID: "node-d", Kind: config.KindNode, Token: "ndb"},
	}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	nodeDUp := newUpstream(http.StatusOK)
	defer nodeDUp.srv.Close()
	nodeDEdge := newEdge(t, "node-d", nodeDUp.srv.URL)
	nodeDMux := http.NewServeMux()
	nodeDMux.Handle("/status", identityStatusHandler("node-d", config.KindNode, "node-d", 0.01, 0.99, nil))
	nodeDMux.Handle("/", nodeDEdge)
	nodeD := startHubSession(t, b.hub, "node-d", "ndb", nodeDMux)
	defer nodeD.Close()

	b.hub.mu.Lock()
	b.hub.affinity["s1"] = "node-c"
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 after a summary", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor called %d times; want 1 for a replacement account", got)
	}
	if got := string(<-nodeDUp.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("replacement upstream body = %q; want a summary without the original prefix", got)
	}
}

// A hintless turn whose affinity is the request source is placed on another
// account in one pass: route rejects a target equal to the source, so no
// "kept" line names the source.
func TestRouteDoesNotKeepTheSourceNode(t *testing.T) {
	buf := captureLog(t)
	b := newHubRig(t, "hub-b", 0.99, 0.01, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", identityStatusHandler("laptop", config.KindNode, "laptop", 0.50, 0.50, nil))
	defer laptop.Close()

	nodeCUp := newUpstream(http.StatusOK)
	defer nodeCUp.srv.Close()
	nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
	nodeCMux.Handle("/", nodeCEdge)
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	const session = "ses_keep_src_0011223344"
	b.hub.mu.Lock()
	b.hub.affinity[session] = "laptop"
	b.hub.mu.Unlock()

	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[]}`))
	req.Header.Set("X-Opencode-Session", session)
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	req.Header.Set(edge.HeaderNewConversation, "1")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 (body %s)", resp.StatusCode, readAll(resp))
	}
	if got := <-nodeCUp.auth; got != "Bearer node-c-key" {
		t.Fatalf("node-c upstream saw %q", got)
	}
	log := buf.String()
	if strings.Contains(log, "place kept") {
		t.Fatalf("log = %q; kept the source that route discards", log)
	}
	if !strings.Contains(log, "place selected node-c") {
		t.Fatalf("log = %q; want the selected target", log)
	}
	b.hub.mu.Lock()
	got := b.hub.affinity[session]
	b.hub.mu.Unlock()
	if got != "node-c" {
		t.Fatalf("affinity = %q; want node-c", got)
	}
}

// After a hub restart the node still sends Home: this hub. That is evidence of
// a known hub-self old side, so the move logs the local pace, not unknown.
func TestRouteLogsKnownHubSelfOldSide(t *testing.T) {
	buf := captureLog(t)
	b := newHubRig(t, "hub-b", 0.20, 0.80, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	const session = "ses_home_self_0011223344"
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[]}`))
	req.Header.Set("X-Opencode-Session", session)
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	req.Header.Set(edge.HeaderMoved, "1")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	log := buf.String()
	if !strings.Contains(log, "move hub-b -> hub-b old_pace=0.0875") {
		t.Fatalf("log = %q; want a known hub-self old side with its own pace", log)
	}
	if strings.Contains(log, "move unknown ->") || strings.Contains(log, "old status unavailable") {
		t.Fatalf("log = %q; a Home header naming this hub is not unknown", log)
	}
}

// A Home header naming this hub is the previous owner, not necessarily the
// serving account: a surviving affinity record is the old side.
func TestRouteHomeSelfUsesAffinityOldSide(t *testing.T) {
	const session = "ses_home_self_affinity_0011223344"

	run := func(t *testing.T, hubPct float64, nodePct, nodeHeadroom float64) (string, *hubRig) {
		t.Helper()
		buf := captureLog(t)
		b := newHubRig(t, "hub-b", hubPct, 1-hubPct, []config.Peer{
			{ID: "laptop", Kind: config.KindNode, Token: "lb"},
			{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
		}, nil)
		laptop := startHubSession(t, b.hub, "laptop", "lb",
			identityStatusHandler("laptop", config.KindNode, "laptop", 0.50, 0.50, nil))
		defer laptop.Close()

		nodeCUp := newUpstream(http.StatusOK)
		defer nodeCUp.srv.Close()
		nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
		nodeCMux := http.NewServeMux()
		nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", nodePct, nodeHeadroom, nil))
		nodeCMux.Handle("/", nodeCEdge)
		nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
		defer nodeC.Close()

		b.hub.mu.Lock()
		b.hub.affinity[session] = "node-c"
		b.hub.mu.Unlock()

		req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions",
			strings.NewReader(`{"model":"m","messages":[]}`))
		req.Header.Set("X-Opencode-Session", session)
		req.Header.Set(edge.HeaderOwner, "hub-b")
		req.Header.Set(edge.HeaderHome, "hub-b")
		req.Header.Set(edge.HeaderMoved, "1")
		resp, err := laptop.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		return buf.String(), b
	}

	// The affinity account outpaces the hub, so it is both the old side and
	// the selected target: a true keep may be logged, but never with the hub
	// as the old account.
	t.Run("affinity peer is old and selected", func(t *testing.T) {
		log, _ := run(t, 0.99, 0.01, 0.99)
		if !strings.Contains(log, "move node-c -> node-c old_pace=0.1113") {
			t.Fatalf("log = %q; want the affinity account as the old side", log)
		}
		if strings.Contains(log, "move hub-b ->") {
			t.Fatalf("log = %q; the hub was named as the old account", log)
		}
		if !strings.Contains(log, "kept current node") {
			t.Fatalf("log = %q; node-c was selected but the move was not a keep", log)
		}
	})

	// The hub outpaces the affinity account, so the move is real: the old side
	// is still the affinity account, and the line must not claim a keep.
	t.Run("affinity peer is old and replaced", func(t *testing.T) {
		log, _ := run(t, 0.01, 0.99, 0.50)
		if !strings.Contains(log, "move node-c -> hub-b") {
			t.Fatalf("log = %q; want node-c as the old side and the hub as the target", log)
		}
		if strings.Contains(log, "move hub-b ->") {
			t.Fatalf("log = %q; the hub was named as the old account", log)
		}
		if strings.Contains(log, "kept current node") {
			t.Fatalf("log = %q; a real move claimed the current node was kept", log)
		}
	})
}

// Finding A-C6 / B-C1: a first placement whose peer answered 429 may have seen
// the body, so the hub must summarize instead of serving the raw prefix.
func TestFirstPlacementPeer429Summarizes(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
	nodeCMux.Handle("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "new")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 after a summary", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor called %d times; want 1 after the peer answered 429", got)
	}
	if got := string(<-b.up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("hub upstream body = %q; want a summary without the original prefix", got)
	}
}

// Finding B-C2: each conversation under one affinity keeps its own serving
// account, so a second conversation is summarized after a move.
func TestPerConversationServingAfterMove(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, countingCompactor(t, &calls))
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	nodeCUp := newUpstream(http.StatusOK)
	defer nodeCUp.srv.Close()

	nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
	nodeCMux.Handle("/", nodeCEdge)
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	link := &HubLink{ID: b.id, Addr: b.addr, Token: "lb", Fingerprint: b.fp}
	router := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	sess, err := router.JoinLink(context.Background(), link, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	laptopEdge := newEdge(t, "laptop", laptopUp.srv.URL)
	laptopEdge.SetForwarder(router)

	send := func(conversation, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", "s1")
		req.Header.Set("X-Opencode-Session-Id", conversation)
		laptopEdge.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d; body %s", conversation, rec.Code, rec.Body.String())
		}
		return rec
	}

	conv2 := `{"model":"m","messages":[` +
		`{"role":"user","content":"CONV2-1"},{"role":"user","content":"CONV2-2"},` +
		`{"role":"user","content":"CONV2-3"},{"role":"user","content":"CONV2-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	conv1 := `{"model":"m","messages":[` +
		`{"role":"user","content":"CONV1-1"},{"role":"user","content":"CONV1-2"},` +
		`{"role":"user","content":"CONV1-3"},{"role":"user","content":"CONV1-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`

	send("conv1", conv1)
	if got := <-nodeCUp.auth; got != "Bearer node-c-key" {
		t.Fatalf("node-c upstream saw %q", got)
	}
	_ = <-nodeCUp.bodies
	send("conv2", conv2)
	if got := <-nodeCUp.auth; got != "Bearer node-c-key" {
		t.Fatalf("node-c upstream saw %q", got)
	}
	_ = <-nodeCUp.bodies

	_ = nodeC.Close()
	eventually(t, func() bool {
		b.hub.mu.Lock()
		defer b.hub.mu.Unlock()
		return b.hub.links["node-c"] == nil
	})

	// conv1 moves; conv2 must not then go raw to the new account.
	send("conv1", conv1)
	if got := string(<-b.up.bodies); strings.Contains(got, "CONV1") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("conv1 body = %q; want a summary", got)
	}
	send("conv2", conv2)
	if got := string(<-b.up.bodies); strings.Contains(got, "CONV2") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("conv2 body = %q; want a summary without the original prefix", got)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("compactor called %d times; want one per conversation", got)
	}
}

// Finding A-C5: a fail-closed 503 is a move on the other hub, not a first
// placement.
func TestCompaction503RetriesAsMove(t *testing.T) {
	var home, servedBy, moved string
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("compaction unavailable")),
		}, nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		home = req.Header.Get(edge.HeaderHome)
		servedBy = req.Header.Get(edge.HeaderServedBy)
		moved = req.Header.Get(edge.HeaderMoved)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.sessions["s1"] = &sessionRecord{OwnerHub: "hub-a", Boot: r.boot, Epoch: 1}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), "hub-a")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want the retry to succeed", rec.Code)
	}
	if home != "hub-a" {
		t.Fatalf("retry Home = %q; a compaction 503 must retry as a move from hub-a", home)
	}
	if servedBy != "" {
		t.Fatalf("retry carried Served-By=%q; want none", servedBy)
	}
	if moved != "1" {
		t.Fatalf("retry Moved=%q; want 1 for a move", moved)
	}
}

// Finding A-C4: a provider burst 429 is passed through, not retried on another
// hub.
func TestBurst429PassesThrough(t *testing.T) {
	var bCalls int
	longBody := `{"error":{"type":"rate_limit_error","message":"Rate limit exceeded."}}` + strings.Repeat(" ", 9000)
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(longBody)),
		}, nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		bCalls++
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.Cache.Put("hub-a", statusAt(0.05, 0.90))
	r.Cache.Put("hub-b", statusAt(0.95, 0.05))

	owner, _, _ := r.Target("s1", "s1", 100, false)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d; want the burst 429 passed through", rec.Code)
	}
	if bCalls != 0 {
		t.Fatalf("the other hub was called %d times for a burst 429", bCalls)
	}
	if got := rec.Body.String(); got != longBody {
		t.Fatalf("body length = %d; want the full %d-byte burst body", len(got), len(longBody))
	}
}

type trackingBody struct {
	r      io.Reader
	closed *bool
}

func (b *trackingBody) Read(p []byte) (int, error) { return b.r.Read(p) }
func (b *trackingBody) Close() error {
	*b.closed = true
	return nil
}

// Finding 4: the passed-through burst body is closed on the node path.
func TestBurst429ClosesBody(t *testing.T) {
	closed := false
	body := `{"error":{"type":"rate_limit_error","message":"Rate limit exceeded."}}`
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       &trackingBody{r: strings.NewReader(body), closed: &closed},
		}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	owner, _, _ := r.Target("s1", "s1", 100, false)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d; want 429", rec.Code)
	}
	if !closed {
		t.Fatal("the burst-429 response body was not closed")
	}
}

// Finding B note: a burst 429 from a peer is passed through by the hub.
func TestHubPeerBurst429PassesThrough(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
	nodeCMux.Handle("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"type":"rate_limit_error","message":"Rate limit exceeded."}}`)
	}))
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "new")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d; want the peer burst 429 passed through", resp.StatusCode)
	}
	if got := readAll(resp); !strings.Contains(got, "rate_limit_error") {
		t.Fatalf("body = %q; want the burst 429 body", got)
	}
	select {
	case got := <-b.up.auth:
		t.Fatalf("the hub fell back to its own key (%q) on a peer burst 429", got)
	default:
	}
}

// Finding A-C2 / B-C5: the epoch table is bounded.
func TestEpochTableIsBounded(t *testing.T) {
	h := &Hub{epochs: map[string]epochRecord{}}
	for i := 0; i < affinityCap+100; i++ {
		if _, malformed, _ := h.acceptEpoch(fmt.Sprintf("session-%d", i), "boot-1"); malformed {
			t.Fatal("valid epoch reported malformed")
		}
	}
	h.mu.Lock()
	epochs, order := len(h.epochs), len(h.epochOrder)
	h.mu.Unlock()
	if epochs > affinityCap || order > affinityCap {
		t.Fatalf("epochs=%d order=%d; want both <= %d", epochs, order, affinityCap)
	}
}

// A note: repeated moves must not duplicate the affinity order entries.
func TestForgetDoesNotDuplicateOrder(t *testing.T) {
	h := &Hub{affinity: map[string]string{}, orderSet: map[string]bool{}}
	for i := 0; i < 20; i++ {
		h.remember("s1", "node-c")
		h.forget("s1")
	}
	h.mu.Lock()
	order := len(h.order)
	h.mu.Unlock()
	if order != 1 {
		t.Fatalf("order has %d entries after repeated moves; want 1", order)
	}
}

// Finding 1: the id the hub answers with is authoritative; a legacy hub block
// without an id must not put the address into the owner header.
func TestLegacyHubIdFromHelloIsAuthoritative(t *testing.T) {
	h := newHubRig(t, "hub-real", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}}, nil)
	link := &HubLink{ID: "legacy.example:9443", Addr: h.addr, Fingerprint: h.fp, Token: "la"}
	if link.ID == h.id {
		t.Fatal("test link already has the authoritative id")
	}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	sess, err := r.JoinLink(context.Background(), link, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	defer sess.Close()
	if link.ID != "hub-real" {
		t.Fatalf("link id = %q; want the id the hub answered with", link.ID)
	}
	owner, _, blocked := r.Target("s1", "s1", 100, false)
	if blocked || owner != "hub-real" {
		t.Fatalf("owner = %q blocked=%v; want hub-real", owner, blocked)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	if !r.Forward(rec, req, []byte(`{}`), owner) {
		t.Fatal("Forward did not handle the request")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 (a legacy link must not be rejected as a wrong owner)", rec.Code)
	}
}

// Finding: an old hub echoes the node id in /hello. That must not rename the
// link to the node's own id, or follow-up requests are served locally.
func TestLegacyHubEchoDoesNotBecomeOwnerID(t *testing.T) {
	oldUp := newUpstream(http.StatusOK)
	localUp := newUpstream(http.StatusOK)
	addr, fp := startFakeOldHub(t, oldUp)

	dir := t.TempDir()
	keyFile := dir + "/key.txt"
	if err := os.WriteFile(keyFile, []byte("node-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := dir + "/config.json"
	cfgBody := fmt.Sprintf(`{
		"id": "laptop",
		"role": "node",
		"listen": "127.0.0.1:0",
		"provider": {"base_url": "http://127.0.0.1:1", "session_header": "X-Opencode-Session"},
		"key_file": %q,
		"key_id": "laptop",
		"session_salt": %q,
		"hub": {"addr": %q, "token": "legacy-token", "fingerprint": %q}
	}`, keyFile, testSalt, addr, fp)
	if err := os.WriteFile(cfgPath, []byte(cfgBody), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load legacy config: %v", err)
	}
	hubs := cfg.HubList()
	if len(hubs) != 1 {
		t.Fatalf("legacy HubList = %d hubs; want 1", len(hubs))
	}
	// The legacy block has no id, so the address is its provisional label.
	if hubs[0].ID != addr {
		t.Fatalf("provisional hub id = %q; want %q", hubs[0].ID, addr)
	}

	link := &HubLink{ID: hubs[0].ID, Addr: hubs[0].Addr, Token: hubs[0].Token, Fingerprint: hubs[0].Fingerprint}
	router := NewNodeRouter(cfg.ID, []*HubLink{link}, cfg.Target, cfg.Policy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = cfg.Provider.SessionHeader
	sess, err := router.JoinLink(context.Background(), link, HelloInfo{
		ID: cfg.ID, Role: config.KindNode, KeyID: cfg.KeyID, ClusterID: cfg.ClusterID,
		SaltFP: SaltFingerprint(cfg.SessionSalt),
	})
	if err != nil {
		t.Fatalf("join legacy hub: %v", err)
	}
	defer sess.Close()
	if link.ID != hubs[0].ID {
		t.Fatalf("link id = %q; an old hub's echo must not override the configured id", link.ID)
	}

	nodeEdge := newEdge(t, "laptop", localUp.srv.URL)
	nodeEdge.SetForwarder(router)
	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", "s1")
		nodeEdge.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d; want 200", i+1, rec.Code)
		}
	}
	for i := 0; i < 2; i++ {
		select {
		case got := <-oldUp.auth:
			if got != "Bearer old-hub-key" {
				t.Fatalf("old hub upstream saw %q", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("request %d was not forwarded to the old hub", i+1)
		}
	}
	select {
	case got := <-localUp.auth:
		t.Fatalf("a request was served locally with the node key (%q)", got)
	default:
	}
}

// startFakeOldHub speaks the pre-dual-hub /hello contract: it answers with the
// node's id and serves relayed requests with its own key.
func startFakeOldHub(t *testing.T, up *upstream) (addr, fingerprint string) {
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
	t.Cleanup(func() { _ = ln.Close() })
	hubEdge := newEdge(t, "old-hub", up.srv.URL)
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
				_ = s.Serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/hello" {
						hubEdge.ServeHTTP(w, r)
						return
					}
					var msg struct {
						ID string `json:"id"`
					}
					_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&msg)
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]string{"id": msg.ID})
				}))
			}(c)
		}
	}()
	return ln.Addr().String(), tlsutil.Fingerprint(cert)
}

// Finding 2: a duplicate hello closes the previous session; a reconnect works.
func TestDuplicateHelloReplacesStaleLink(t *testing.T) {
	h := newHubRig(t, "hub-a", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	join := func() *tunnel.Session {
		sess, _, err := Join(ctx, h.addr, h.fp, "hub-a", HelloInfo{ID: "laptop", Token: "la", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop"})
		if err != nil {
			t.Fatalf("join: %v", err)
		}
		return sess
	}
	first := join()
	eventually(t, func() bool {
		h.hub.mu.Lock()
		defer h.hub.mu.Unlock()
		return h.hub.links["laptop"] != nil
	})
	h.hub.mu.Lock()
	firstLink := h.hub.links["laptop"]
	h.hub.mu.Unlock()
	second := join()
	eventually(t, func() bool {
		h.hub.mu.Lock()
		defer h.hub.mu.Unlock()
		return h.hub.links["laptop"] != nil && h.hub.links["laptop"] != firstLink
	})

	// The old session must not keep serving.
	oldReq, _ := http.NewRequest(http.MethodPost, "http://hub-a/v1/chat/completions", strings.NewReader(`{}`))
	oldReq.Header.Set("X-Opencode-Session", "old")
	oldCtx, oldCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer oldCancel()
	oldReq = oldReq.WithContext(oldCtx)
	if resp, err := first.Transport().RoundTrip(oldReq); err == nil {
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Fatal("the replaced session still served a request")
		}
	}

	if code, err := sessionStatus(second, "new", ""); err != nil || code != http.StatusOK {
		t.Fatalf("new session status = %d, %v; want 200", code, err)
	}

	// A clean reconnect also gets a working link.
	_ = second.Close()
	eventually(t, func() bool {
		h.hub.mu.Lock()
		defer h.hub.mu.Unlock()
		return h.hub.links["laptop"] == nil
	})
	third := join()
	defer third.Close()
	if code, err := sessionStatus(third, "again", ""); err != nil || code != http.StatusOK {
		t.Fatalf("reconnected session status = %d, %v; want 200", code, err)
	}
}

func sessionStatus(sess *tunnel.Session, sessionID, epoch string) (int, error) {
	req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", sessionID)
	if epoch != "" {
		req.Header.Set(edge.HeaderEpoch, epoch)
	}
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// Finding 4: a serving hint whose link disappeared after its status was cached
// is a move: summarize or refuse, never 429 and never the raw prefix.
func TestHintedPeerUnreachableBecomesMove(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.2, 0.8, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", http.NotFoundHandler())

	// The hint resolved a moment ago, then the link dropped.
	b.hub.mu.Lock()
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.2, 0.8), key: "node-c", role: config.KindNode, at: time.Now()}
	b.hub.mu.Unlock()
	_ = nodeC.Close()
	eventually(t, func() bool {
		b.hub.mu.Lock()
		defer b.hub.mu.Unlock()
		return b.hub.links["node-c"] == nil
	})

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-a")
	req.Header.Set(edge.HeaderServedBy, "node-c")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want the move to summarize (200)", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor called %d times; want 1", got)
	}
	if got := string(<-b.up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("upstream body = %q; want a summary without the original prefix", got)
	}
}

// Finding 5a: a failed target on a first placement falls back to the hub's own
// key without compaction.
func TestFirstPlacementPeerFailureFallsBackLocally(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.95, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	b.hub.mu.Lock()
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.01, 0.99), key: "node-c", role: config.KindNode, at: time.Now()}
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[{"role":"user","content":"first"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "fresh")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 from the hub's own key", resp.StatusCode)
	}
	if got := string(<-b.up.bodies); got != body {
		t.Fatalf("first-placement body = %q; want the full body", got)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times; a first placement must not compact", got)
	}
}

// Finding 5b: a failed target on an existing session is a move: summarize, or
// refuse when no compactor exists.
func TestKnownSessionPeerFailureSummarizes(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.95, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	b.hub.mu.Lock()
	b.hub.affinity["known"] = "node-c"
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.01, 0.99), key: "node-c", role: config.KindNode, at: time.Now()}
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "known")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 after a summary", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor called %d times; want 1", got)
	}
	if got := string(<-b.up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("upstream body = %q; want a summary without the original prefix", got)
	}
}

// Finding 5b: without a compactor a failed target on an existing session is
// refused with 503 rather than serving the raw prefix locally.
func TestKnownSessionPeerFailureWithoutCompactorIs503(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.95, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	b.hub.mu.Lock()
	b.hub.affinity["known"] = "node-c"
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.01, 0.99), key: "node-c", role: config.KindNode, at: time.Now()}
	b.hub.mu.Unlock()

	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"x"}]}`))
	req.Header.Set("X-Opencode-Session", "known")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 when a move cannot be summarized", resp.StatusCode)
	}
	select {
	case got := <-b.up.auth:
		t.Fatalf("upstream was called (%q) without a summary", got)
	default:
	}
}

// Finding 6: a session last served remotely cannot fall back to the local key
// when no hub is reachable; the router blocks it so the edge can return 503.
func TestRemoteServingSessionBlocksLocalFallback(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: false, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: false, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.sessions["remote"] = &sessionRecord{
		OwnerHub: "hub-a", ServingKey: "node-c",
		Served: map[string]string{"remote": "node-c"}, Boot: r.boot, Epoch: 1,
	}
	id, moved, blocked := r.Target("remote", "remote", 100, false)
	if id != "" || moved || !blocked {
		t.Fatalf("Target = %q moved=%v blocked=%v; want a blocked local fallback", id, moved, blocked)
	}

	r.sessions["local"] = &sessionRecord{
		OwnerHub: "", ServingKey: "laptop",
		Served: map[string]string{"local": "laptop"}, Boot: r.boot, Epoch: 1,
	}
	id, moved, blocked = r.Target("local", "local", 100, false)
	if id != "" || moved || blocked {
		t.Fatalf("local Target = %q moved=%v blocked=%v; want local serving", id, moved, blocked)
	}
}

// Finding 7: a hung status probe marks the link unhealthy after two failures
// and healthy again after one success plus the hysteresis.
func TestHealthPollMarksHungHubUnhealthy(t *testing.T) {
	var hang atomic.Bool
	hang.Store(true)
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if hang.Load() {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		return statusResponse(50, 0.9), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.PollLink(ctx, "hub-a", 10*time.Millisecond, 5*time.Millisecond, 20*time.Millisecond)

	eventually(t, func() bool { return !r.linkHealthy("hub-a") })
	hang.Store(false)
	eventually(t, func() bool { return r.linkHealthy("hub-a") })
}

// Finding 9: a malformed epoch is refused with 400, and a stale epoch with 409.
func TestEpochRejectsStaleAndMalformed(t *testing.T) {
	h := newHubRig(t, "hub-a", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}}, nil)
	laptop := startHubSession(t, h.hub, "laptop", "la", http.NotFoundHandler())
	defer laptop.Close()

	if code, err := sessionStatus(laptop, "s1", "boot-2"); err != nil || code != http.StatusOK {
		t.Fatalf("first epoch status = %d, %v; want 200", code, err)
	}
	if code, err := sessionStatus(laptop, "s1", "boot-1"); err != nil || code != http.StatusConflict {
		t.Fatalf("stale epoch status = %d, %v; want 409", code, err)
	}
	if code, err := sessionStatus(laptop, "s1", "nonsense"); err != nil || code != http.StatusBadRequest {
		t.Fatalf("malformed epoch status = %d, %v; want 400", code, err)
	}
	if code, err := sessionStatus(laptop, "s1", "boot-3"); err != nil || code != http.StatusOK {
		t.Fatalf("newer epoch status = %d, %v; want 200", code, err)
	}
}

// Finding A-C3: concurrent requests for one affinity must not use a record
// after its lock was released. -race is unavailable on this host, so this
// exercises the paths and the snapshot copy instead.
func TestConcurrentRequestsForOneAffinity(t *testing.T) {
	var calls int32
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Cache.Put("hub-a", statusAt(0.05, 0.90))

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, blocked := r.Target("aff", "conv", 100, false); blocked {
				t.Error("a reachable hub produced a blocked target")
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
			req.Header.Set("X-Opencode-Session", "aff")
			rec := httptest.NewRecorder()
			if !r.Forward(rec, req, []byte(`{}`), "hub-a") || rec.Code != http.StatusOK {
				t.Errorf("Forward status = %d", rec.Code)
			}
		}()
	}
	wg.Wait()
	if got := atomic.LoadInt32(&calls); got != 50 {
		t.Fatalf("forward calls = %d; want 50", got)
	}
	rec, ok := r.snapshot("aff")
	if !ok || rec.OwnerHub != "hub-a" {
		t.Fatalf("record = %+v ok=%v; want hub-a", rec, ok)
	}
}

// Finding 1a: a first-placement fallback serves with the hub's key; a later
// hint-less request must keep using the hub, not the reconnected peer.
func TestFirstPlacementFallbackAffinityStaysHub(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	b.hub.mu.Lock()
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.01, 0.99), key: "node-c", role: config.KindNode, at: time.Now()}
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[{"role":"user","content":"PREFIX-RAW"}]}`
	send := func(session string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", session)
		req.Header.Set(edge.HeaderOwner, "hub-b")
		req.Header.Set(edge.HeaderHome, "hub-b")
		resp, err := laptop.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := send("s1")
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first status = %d; want 200 from the hub key", resp.StatusCode)
	}
	b.hub.mu.Lock()
	aff := b.hub.affinity["s1"]
	b.hub.mu.Unlock()
	if aff != "" {
		t.Fatalf("affinity after hub-key fallback = %q; want the hub (\"\")", aff)
	}

	// The peer comes back within the status TTL.
	nodeCUp := newUpstream(http.StatusOK)
	defer nodeCUp.srv.Close()
	nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
	nodeCMux.Handle("/", nodeCEdge)
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	resp = send("s1")
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("second status = %d; want 200", resp.StatusCode)
	}
	select {
	case got := <-nodeCUp.auth:
		t.Fatalf("the reconnected peer received the hint-less request (%q)", got)
	case <-time.After(100 * time.Millisecond):
	}
}

// Finding 1b: a moved request whose target link is gone is refused/summarized;
// a later hint-less request must stay a move, not go raw to the reconnected peer.
func TestMovedFallbackAffinityStaysMove(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil) // no compactor: the move must be refused
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	b.hub.mu.Lock()
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.01, 0.99), key: "node-c", role: config.KindNode, at: time.Now()}
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[{"role":"user","content":"PREFIX-RAW"}]}`
	send := func(session string, headers map[string]string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", session)
		req.Header.Set(edge.HeaderOwner, "hub-b")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := laptop.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := send("s2", map[string]string{edge.HeaderMoved: "1", edge.HeaderHome: "hub-a"})
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("move status = %d; want 503 without a compactor", resp.StatusCode)
	}
	b.hub.mu.Lock()
	aff, moved := b.hub.affinity["s2"], b.hub.moved[movedKey("s2", "s2")]
	b.hub.mu.Unlock()
	if aff != "" || !moved {
		t.Fatalf("after the refused move affinity=%q moved=%v; want hub and moved", aff, moved)
	}

	nodeCUp := newUpstream(http.StatusOK)
	defer nodeCUp.srv.Close()
	nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
	nodeCMux.Handle("/", nodeCEdge)
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	resp = send("s2", map[string]string{edge.HeaderHome: "hub-b"})
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("hint-less status = %d; want the move to stay refused (503)", resp.StatusCode)
	}
	select {
	case got := <-nodeCUp.auth:
		t.Fatalf("the reconnected peer received the raw prefix (%q)", got)
	case <-time.After(100 * time.Millisecond):
	}
}

// Finding 2: a moved conversation too short to summarize is forwarded as it is
// (it is all verbatim tail), while the same body as a first placement may also
// be sent raw. Refusing the short move used to deadlock a conversation a
// client-side compaction had just shortened.
func TestShortMovedConversationForwardsVerbatim(t *testing.T) {
	var calls int32
	comp := countingCompactorWith(t, &calls, compact.Config{KeepRecent: 8})
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, comp)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	body := `{"model":"m","messages":[{"role":"user","content":"SHORT-1"},{"role":"user","content":"SHORT-2"},{"role":"user","content":"SHORT-3"},{"role":"user","content":"SHORT-4"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "moved")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-a")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("short moved status = %d; want 200", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times for a short conversation", got)
	}
	select {
	case got := <-b.up.bodies:
		if string(got) != body {
			t.Fatalf("short moved body = %q; want the original", got)
		}
	case <-time.After(time.Second):
		t.Fatal("the new account never received the short moved conversation")
	}

	// The identical body as a first placement is allowed to pass raw.
	req, _ = http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "fresh")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err = laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first placement status = %d; want 200", resp.StatusCode)
	}
	if got := string(<-b.up.bodies); got != body {
		t.Fatalf("first placement body = %q; want the original", got)
	}
}

// Finding 3: the per-conversation Served map is bounded.
func TestServedMapIsBounded(t *testing.T) {
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		markWrote(req)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{edge.HeaderServedBy: []string{"node-c"}},
			Body:       io.NopCloser(strings.NewReader("ok")),
		}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.sessions["aff"] = &sessionRecord{OwnerHub: "hub-a", Boot: r.boot, Epoch: 1}
	for i := 0; i < 20000; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", "aff")
		req.Header.Set("X-Opencode-Session-Id", fmt.Sprintf("conv-%d", i))
		rec := httptest.NewRecorder()
		r.Forward(rec, req, []byte(`{}`), "hub-a")
	}
	rec, ok := r.snapshot("aff")
	if !ok {
		t.Fatal("record missing")
	}
	if len(rec.Served) > servedCap || len(rec.ServedOrder) > servedCap {
		t.Fatalf("Served=%d ServedOrder=%d; want <= %d", len(rec.Served), len(rec.ServedOrder), servedCap)
	}
	if len(rec.Sent) > stateCap || len(rec.SentOrder) > stateCap {
		t.Fatalf("Sent=%d SentOrder=%d; want <= %d", len(rec.Sent), len(rec.SentOrder), stateCap)
	}
}

// Finding 4: a burst 429 body over 8 KiB is passed through whole by a hub peer.
func TestHubPeerBurst429KeepsFullBody(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	longBody := `{"error":{"type":"rate_limit_error","message":"Rate limit exceeded."}}` + strings.Repeat(" ", 9000)
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
	nodeCMux.Handle("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, longBody)
	}))
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "new")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got := readAll(resp)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d; want 429", resp.StatusCode)
	}
	if got != longBody {
		t.Fatalf("body length = %d; want the full %d-byte burst body", len(got), len(longBody))
	}
}

// Finding 5: after a move, an evicted summary does not turn the next turn raw.
func TestMovedSessionSurvivesSummaryEviction(t *testing.T) {
	var calls int32
	comp := countingCompactorWith(t, &calls, compact.Config{KeepRecent: 2, CacheSize: 1})
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, comp)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	nodeCUp := newUpstream(http.StatusOK)
	defer nodeCUp.srv.Close()
	nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
	nodeCMux.Handle("/", nodeCEdge)
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	link := &HubLink{ID: b.id, Addr: b.addr, Token: "lb", Fingerprint: b.fp}
	router := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	sess, err := router.JoinLink(context.Background(), link, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	laptopEdge := newEdge(t, "laptop", laptopUp.srv.URL)
	laptopEdge.SetForwarder(router)

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"CONV-1"},{"role":"user","content":"CONV-2"},` +
		`{"role":"user","content":"CONV-3"},{"role":"user","content":"CONV-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	send := func() {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", "s1")
		req.Header.Set("X-Opencode-Session-Id", "conv")
		laptopEdge.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; body %s", rec.Code, rec.Body.String())
		}
	}
	send() // first placement on node-c
	_ = <-nodeCUp.bodies
	_ = nodeCUp.auth
	_ = nodeC.Close()
	eventually(t, func() bool {
		b.hub.mu.Lock()
		defer b.hub.mu.Unlock()
		return b.hub.links["node-c"] == nil
	})

	send() // move: summary on the hub key
	if got := string(<-b.up.bodies); !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("first move body = %q; want a summary", got)
	}
	// Evict the conversation's summary from the cache.
	if _, err := b.hub.compactor.Prepare(context.Background(), "evict", []byte(body), true); err != nil {
		t.Fatal(err)
	}
	send() // same session after eviction: must summarize again, never raw
	if got := string(<-b.up.bodies); strings.Contains(got, "CONV-") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("post-eviction body = %q; want a fresh summary, not the raw prefix", got)
	}
	if got := atomic.LoadInt32(&calls); got < 3 {
		t.Fatalf("compactor calls = %d; want the move, the eviction and the re-summary", got)
	}
}

// Finding 6: a transport error after the peer link exists counts as sent, so the
// hub summarizes instead of serving the raw prefix.
func TestFirstPlacementTransportErrorSummarizes(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	b.hub.mu.Lock()
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.01, 0.99), key: "node-c", role: config.KindNode, at: time.Now()}
	b.hub.links["node-c"] = &link{
		tr:   roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, fmt.Errorf("connection reset") }),
		kind: config.KindNode,
	}
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "new")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200 after a summary", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor called %d times; want 1 after a transport error", got)
	}
	if got := string(<-b.up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("hub upstream body = %q; want a summary", got)
	}
}

// Finding 5: the moved-session set is bounded like the affinity table.
func TestMovedSetIsBounded(t *testing.T) {
	h := &Hub{moved: map[string]bool{}}
	for i := 0; i < affinityCap+100; i++ {
		h.markMoved(fmt.Sprintf("session-%d", i), "conv")
	}
	h.mu.Lock()
	moved, order := len(h.moved), len(h.movedOrder)
	h.mu.Unlock()
	if moved > affinityCap || order > affinityCap {
		t.Fatalf("moved=%d order=%d; want both <= %d", moved, order, affinityCap)
	}
}

// Finding: a non-burst 429 means an account may have seen the body; the retry
// is a move, not a first placement.
func TestNonBurst429RetriesAsMove(t *testing.T) {
	var home, moved string
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"error":{"type":"quota_exceeded","message":"No allowance left."}}`)),
		}, nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		home = req.Header.Get(edge.HeaderHome)
		moved = req.Header.Get(edge.HeaderMoved)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	owner, _, _ := r.Target("s1", "s1", 100, false)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want the retry to succeed", rec.Code)
	}
	if home != "hub-a" || moved != "1" {
		t.Fatalf("retry Home=%q Moved=%q; want hub-a and 1", home, moved)
	}
}

// Finding: a transport error may have lost a response, so the retry is a move.
func TestTransportErrorRetriesAsMove(t *testing.T) {
	var home, moved string
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		markWrote(req)
		return nil, fmt.Errorf("connection reset")
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		home = req.Header.Get(edge.HeaderHome)
		moved = req.Header.Get(edge.HeaderMoved)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	owner, _, _ := r.Target("s1", "s1", 100, false)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want the retry to succeed", rec.Code)
	}
	if home != "hub-a" || moved != "1" {
		t.Fatalf("retry Home=%q Moved=%q; want hub-a and 1", home, moved)
	}
}

// A caller that cancels while the request is in flight did not make the hub
// fail. Keep the session's owner and both links, and do not retry on a context
// that is already canceled (the retry would fail instantly and take the second
// hub down with it).
func TestClientCancelDoesNotFailOver(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var bCalls int32
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		markWrote(req)
		cancel()
		return nil, req.Context().Err()
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&bCalls, 1)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.sessions["s1"] = &sessionRecord{
		OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1,
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req = req.WithContext(ctx)
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	if !r.Forward(rec, req, []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the request")
	}
	if got := atomic.LoadInt32(&bCalls); got != 0 {
		t.Fatalf("hub-b got %d attempt(s); want none on a caller cancel", got)
	}
	got, ok := r.snapshot("s1")
	if !ok {
		t.Fatal("session record disappeared")
	}
	if got.OwnerHub != "hub-a" || got.HomeHub != "hub-a" || got.Epoch != 1 || got.moved("s1") {
		t.Fatalf("record changed on a caller cancel: %+v", got)
	}
	if !got.Sent["s1"] {
		t.Fatal("a written request should stay marked sent after a caller cancel")
	}
	if !r.linkHealthy("hub-a") || !r.linkHealthy("hub-b") {
		t.Fatal("a caller cancel marked a link unhealthy")
	}
}

// A request whose context is already done never reaches a hub.
func TestCanceledRequestSkipsHub(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var calls int32
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.sessions["s1"] = &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req = req.WithContext(ctx)
	req.Header.Set("X-Opencode-Session", "s1")
	if !r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the request")
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("hub got %d attempt(s); want none for an already-canceled request", got)
	}
	if got, _ := r.snapshot("s1"); got.OwnerHub != "hub-a" || got.Epoch != 1 || got.moved("s1") {
		t.Fatalf("record changed on a canceled request: %+v", got)
	}
}

// A caller that cancels while the hub is relaying must not look like a node
// failure: the hub keeps the node's cached status and the session's affinity,
// and does not record a move that never happened.
func TestHubCancelDoesNotMarkNodeFailed(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.2, 0.8, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()

	relayed := make(chan struct{}, 1)
	b.hub.mu.Lock()
	b.hub.links["node-c"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		select {
		case relayed <- struct{}{}:
		default:
		}
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}
	b.hub.cached["node-c"] = statusEntry{s: statusAt(0.2, 0.8), key: "node-c", role: config.KindNode, at: time.Now()}
	b.hub.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-a")
	req.Header.Set(edge.HeaderServedBy, "node-c")

	done := make(chan struct{})
	go func() {
		defer close(done)
		if resp, err := laptop.Transport().RoundTrip(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()
	<-relayed
	cancel()
	<-done

	eventually(t, func() bool {
		b.hub.mu.Lock()
		defer b.hub.mu.Unlock()
		return b.hub.affinity["s1"] == "node-c" || b.hub.moved[movedKey("s1", "s1")]
	})
	b.hub.mu.Lock()
	moved := b.hub.moved[movedKey("s1", "s1")]
	affinity := b.hub.affinity["s1"]
	_, cached := b.hub.cached["node-c"]
	b.hub.mu.Unlock()
	if moved {
		t.Fatal("a caller cancel marked the conversation moved")
	}
	if affinity != "node-c" {
		t.Fatalf("affinity = %q; want node-c", affinity)
	}
	if !cached {
		t.Fatal("a caller cancel dropped the node's cached status")
	}
}

// Finding: an existing record whose hub owner is down is a move even when no
// serving key came back from the previous request.
func TestOwnerFailoverWithEmptyServingKeyIsMoved(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.sessions["s1"] = &sessionRecord{OwnerHub: "hub-a", Sent: map[string]bool{"s1": true}, Boot: r.boot, Epoch: 1}
	r.SetLinkHealthy("hub-a", false)

	owner, moved, blocked := r.Target("s1", "s1", 100, false)
	if blocked || owner != "hub-b" || !moved {
		t.Fatalf("Target = %q moved=%v blocked=%v; want hub-b moved", owner, moved, blocked)
	}
	rec, ok := r.snapshot("s1")
	if !ok || rec.HomeHub != "hub-a" || !rec.moved("s1") {
		t.Fatalf("record = %+v; want Home hub-a and Moved", rec)
	}
}

// Finding: a brand-new session still gets a normal first placement.
func TestNewSessionStillFirstPlacement(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	owner, moved, blocked := r.Target("fresh", "fresh", 100, false)
	if blocked || owner != "hub-a" || moved {
		t.Fatalf("Target = %q moved=%v blocked=%v; want a plain first placement", owner, moved, blocked)
	}
	rec, ok := r.snapshot("fresh")
	if !ok || rec.moved("fresh") || rec.HomeHub != "hub-a" {
		t.Fatalf("record = %+v; want first placement on hub-a", rec)
	}
}

// B3-C1: a new conversation under a moved affinity is a first placement; only
// the conversation that actually moved is summarized.
func TestNewConversationAfterMoveFirstPlacement(t *testing.T) {
	var calls int32
	comp := countingCompactorWith(t, &calls, compact.Config{KeepRecent: 8})
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, comp)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	nodeCUp := newUpstream(http.StatusOK)
	defer nodeCUp.srv.Close()
	nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.01, 0.99, nil))
	nodeCMux.Handle("/", nodeCEdge)
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	link := &HubLink{ID: b.id, Addr: b.addr, Token: "lb", Fingerprint: b.fp}
	router := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	sess, err := router.JoinLink(context.Background(), link, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	laptopEdge := newEdge(t, "laptop", laptopUp.srv.URL)
	laptopEdge.SetForwarder(router)
	send := func(conv, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", "s1")
		req.Header.Set("X-Opencode-Session-Id", conv)
		laptopEdge.ServeHTTP(rec, req)
		return rec
	}

	conv1 := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},` +
		`{"role":"user","content":"d"},{"role":"user","content":"e"},{"role":"user","content":"f"},` +
		`{"role":"user","content":"g"},{"role":"user","content":"tail"}]}`
	conv2 := `{"model":"m","messages":[{"role":"user","content":"sub-1"},{"role":"user","content":"sub-2"},{"role":"user","content":"sub-3"}]}`

	if rec := send("conv1", conv1); rec.Code != http.StatusOK {
		t.Fatalf("conv1 first placement = %d", rec.Code)
	}
	_ = <-nodeCUp.bodies
	_ = nodeCUp.auth
	_ = nodeC.Close()
	eventually(t, func() bool {
		b.hub.mu.Lock()
		defer b.hub.mu.Unlock()
		return b.hub.links["node-c"] == nil
	})

	if rec := send("conv1", conv1); rec.Code != http.StatusOK {
		t.Fatalf("conv1 move = %d; want 200 summary", rec.Code)
	}
	if got := string(<-b.up.bodies); !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("conv1 move body = %q; want a summary", got)
	}

	// A new subagent conversation has no serving account; it is a first
	// placement even though its affinity moved.
	if rec := send("conv2", conv2); rec.Code != http.StatusOK {
		t.Fatalf("conv2 first placement = %d; want 200, not 503", rec.Code)
	}
	if got := string(<-b.up.bodies); got != conv2 {
		t.Fatalf("conv2 body = %q; want the raw first placement", got)
	}

	// The moved conversation still summarizes on its later turn.
	if rec := send("conv1", conv1); rec.Code != http.StatusOK {
		t.Fatalf("conv1 later turn = %d", rec.Code)
	}
	if got := string(<-b.up.bodies); !strings.Contains(got, "THE SUMMARY") || strings.Contains(got, "PREFIX") {
		t.Fatalf("conv1 later body = %q; want a summary without the original prefix", got)
	}
	if got := atomic.LoadInt32(&calls); got < 1 {
		t.Fatalf("compactor calls = %d; want at least the conv1 move", got)
	}
}

// B3-C1: a conversation not in Served and never sent is not marked moved by an
// owner failover; a missed parent conversation still marks the one that was.
func TestOwnerFailoverMarksOnlyServedConversations(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.sessions["s1"] = &sessionRecord{
		OwnerHub: "hub-a",
		Served:   map[string]string{"parent": "hub-a", "other": "node-c"},
		Boot:     r.boot,
		Epoch:    1,
	}
	r.SetLinkHealthy("hub-a", false)
	if _, moved, blocked := r.Target("s1", "sub", 100, false); blocked || moved {
		t.Fatalf("new conversation moved=%v blocked=%v; want a first placement", moved, blocked)
	}
	rec, _ := r.snapshot("s1")
	if rec.moved("sub") {
		t.Fatal("a never-served conversation was marked moved")
	}
	if !rec.moved("parent") {
		t.Fatal("a conversation served by the failed owner was not marked moved")
	}
	if rec.moved("other") {
		t.Fatal("a conversation served by a different live account was marked moved")
	}
}

// A3-C1: a dial failure writes nothing, so a short first prompt is a normal
// first placement and must not become a 503.
func TestDialFailureShortPromptFirstPlacement(t *testing.T) {
	var calls int32
	comp := countingCompactorWith(t, &calls, compact.Config{KeepRecent: 8})
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, comp)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("dial tcp: connection refused")
	})}
	linkB := &HubLink{ID: b.id, Addr: b.addr, Token: "lb", Fingerprint: b.fp}
	router := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Rnd = func() float64 { return 0 }
	sess, err := router.JoinLink(context.Background(), linkB, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	laptopEdge := newEdge(t, "laptop", laptopUp.srv.URL)
	laptopEdge.SetForwarder(router)

	body := `{"model":"m","messages":[{"role":"user","content":"first"},{"role":"user","content":"second"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	laptopEdge.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("dial-failure first prompt = %d; want 200, not 503", rec.Code)
	}
	if got := string(<-b.up.bodies); got != body {
		t.Fatalf("hub body = %q; want the raw first placement", got)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times for a first placement", got)
	}
}

// A3-C1: a transport error after the request was written is a move, but a
// body that is only the verbatim tail carries no prefix to hide: it is
// forwarded to the next account instead of refused.
func TestWrittenTransportErrorShortPromptForwards(t *testing.T) {
	var calls int32
	comp := countingCompactorWith(t, &calls, compact.Config{KeepRecent: 8})
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, comp)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		markWrote(req)
		return nil, fmt.Errorf("connection reset")
	})}
	linkB := &HubLink{ID: b.id, Addr: b.addr, Token: "lb", Fingerprint: b.fp}
	router := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Rnd = func() float64 { return 0 }
	router.Cache.Put("hub-a", statusAt(0.01, 0.99))
	router.Cache.Put("hub-b", statusAt(0.90, 0.50))
	sess, err := router.JoinLink(context.Background(), linkB, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	laptopEdge := newEdge(t, "laptop", laptopUp.srv.URL)
	laptopEdge.SetForwarder(router)

	body := `{"model":"m","messages":[{"role":"user","content":"first"},{"role":"user","content":"second"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	laptopEdge.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("written-error short prompt = %d; want 200", rec.Code)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times for a tail-only body", got)
	}
	select {
	case got := <-b.up.bodies:
		if string(got) != body {
			t.Fatalf("next account body = %q; want the original", got)
		}
	case <-time.After(time.Second):
		t.Fatal("the next account never received the short moved prompt")
	}
}

// B3-C2: when no retry target exists, the first response body is still written
// even if the body's Close would break later reads.
func TestFinalUnretriedResponseBodyIsIntact(t *testing.T) {
	body := "compaction unavailable for a move\n"
	var closed bool
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/status" {
			return statusResponse(1, 0.90), nil
		}
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     http.Header{"Content-Length": []string{fmt.Sprintf("%d", len(body))}},
			Body:       &closeBreakingBody{data: []byte(body), closed: &closed},
		}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	owner, _, _ := r.Target("s1", "s1", 100, false)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", rec.Code)
	}
	if got := rec.Body.String(); got != body {
		t.Fatalf("body = %q; want the full %q", got, body)
	}
	if !closed {
		t.Fatal("the final response body was not closed")
	}
}

type closeBreakingBody struct {
	data   []byte
	pos    int
	closed *bool
}

func (b *closeBreakingBody) Read(p []byte) (int, error) {
	if *b.closed {
		return 0, fmt.Errorf("body closed")
	}
	if b.pos >= len(b.data) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.pos:])
	b.pos += n
	return n, nil
}

func (b *closeBreakingBody) Close() error {
	*b.closed = true
	return nil
}

// AC6: an owner failover leaves a conversation served by a still-live node key
// on that node, with no compaction.
func TestOwnerFailoverSameNodeKeyNoCompaction(t *testing.T) {
	var calls int32
	comp := countingCompactorWith(t, &calls, compact.Config{KeepRecent: 2})
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}, comp)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	nodeCUp := newUpstream(http.StatusOK)
	defer nodeCUp.srv.Close()
	nodeCEdge := newEdge(t, "node-c", nodeCUp.srv.URL)
	nodeCMux := http.NewServeMux()
	nodeCMux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.5, 0.8, nil))
	nodeCMux.Handle("/", nodeCEdge)
	nodeC := startHubSession(t, b.hub, "node-c", "ncb", nodeCMux)
	defer nodeC.Close()

	linkA := &HubLink{ID: "hub-a", Healthy: false, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: b.id, Addr: b.addr, Token: "lb", Fingerprint: b.fp}
	router := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Rnd = func() float64 { return 0 }
	router.sessions["s1"] = &sessionRecord{
		OwnerHub:   "hub-a",
		ServingKey: "node-c",
		Served:     map[string]string{"conv1": "node-c"},
		Boot:       router.boot,
		Epoch:      1,
	}
	sess, err := router.JoinLink(context.Background(), linkB, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	laptopEdge := newEdge(t, "laptop", laptopUp.srv.URL)
	laptopEdge.SetForwarder(router)

	body := `{"model":"m","messages":[{"role":"user","content":"FULL-BODY"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set("X-Opencode-Session-Id", "conv1")
	laptopEdge.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 on the same node key", rec.Code)
	}
	if got := string(<-nodeCUp.bodies); got != body {
		t.Fatalf("node-c body = %q; want the full body", got)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times; want 0 for a same-node-key continuation", got)
	}
	select {
	case got := <-b.up.auth:
		t.Fatalf("the hub key was used (%q) instead of node-c", got)
	default:
	}
}

// A sibling conversation's serving key must not make a new conversation moved.
func TestNewConversationIgnoresSiblingServingKey(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: false, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.sessions["s1"] = &sessionRecord{
		OwnerHub:   "hub-a",
		ServingKey: "node-c",
		Served:     map[string]string{"conv1": "node-c"},
		Boot:       r.boot,
		Epoch:      1,
	}
	owner, moved, blocked := r.Target("s1", "conv2", 100, false)
	if blocked || owner != "hub-b" || moved {
		t.Fatalf("Target = %q moved=%v blocked=%v; want a first placement on hub-b", owner, moved, blocked)
	}
	rec, _ := r.snapshot("s1")
	if rec.HomeHub != "hub-b" || rec.moved("conv2") {
		t.Fatalf("record = %+v; want Home hub-b and no move for conv2", rec)
	}
	if rec.Served["conv1"] != "node-c" {
		t.Fatalf("sibling serving hint changed: %q", rec.Served["conv1"])
	}
}

// A conversation served by the failed owner's own key is a move.
func TestOwnerFailoverServedByDeadOwnerIsMoved(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: false, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return statusResponse(50, 0.5), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.sessions["s1"] = &sessionRecord{
		OwnerHub: "hub-a",
		Served:   map[string]string{"conv1": "hub-a"},
		Boot:     r.boot,
		Epoch:    1,
	}
	owner, moved, blocked := r.Target("s1", "conv1", 100, false)
	if blocked || owner != "hub-b" || !moved {
		t.Fatalf("Target = %q moved=%v blocked=%v; want a move to hub-b", owner, moved, blocked)
	}
	rec, _ := r.snapshot("s1")
	if rec.HomeHub != "hub-a" || !rec.moved("conv1") {
		t.Fatalf("record = %+v; want Home hub-a and moved", rec)
	}
}

// A4-C2: a conversation written to a hub with no serving key must not fall
// back to the local key when no hub is reachable.
func TestNoHubSentConversationBlocksLocalFallback(t *testing.T) {
	localUp := newUpstream(http.StatusOK)
	defer localUp.srv.Close()
	e := newEdge(t, "laptop", localUp.srv.URL)
	r := NewNodeRouter("laptop", nil, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.sessions["s1"] = &sessionRecord{
		OwnerHub: "", ServingKey: "",
		Sent: map[string]bool{"conv": true},
		Boot: r.boot, Epoch: 1,
	}
	e.SetForwarder(r)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set("X-Opencode-Session-Id", "conv")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 when a sent conversation has no hub", rec.Code)
	}
	select {
	case got := <-localUp.auth:
		t.Fatalf("the local key served a sent conversation (%q)", got)
	default:
	}
}

// A4-C3: a new conversation under a known affinity is a first placement even
// when the session target changes; a legacy/no-marker request stays safe.
func TestNewConversationMarkerSkipsSessionMove(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
		{ID: "node-d", Kind: config.KindNode, Token: "ndb"},
	}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	nodeDUp := newUpstream(http.StatusOK)
	defer nodeDUp.srv.Close()
	nodeDEdge := newEdge(t, "node-d", nodeDUp.srv.URL)
	nodeDMux := http.NewServeMux()
	nodeDMux.Handle("/status", identityStatusHandler("node-d", config.KindNode, "node-d", 0.01, 0.99, nil))
	nodeDMux.Handle("/", nodeDEdge)
	nodeD := startHubSession(t, b.hub, "node-d", "ndb", nodeDMux)
	defer nodeD.Close()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	send := func(session string, headers map[string]string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", session)
		req.Header.Set(edge.HeaderOwner, "hub-b")
		req.Header.Set(edge.HeaderHome, "hub-b")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := laptop.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	b.hub.mu.Lock()
	b.hub.affinity["new"] = "node-c"
	b.hub.mu.Unlock()
	resp := send("new", map[string]string{edge.HeaderNewConversation: "1"})
	if got := string(<-nodeDUp.bodies); got != body {
		t.Fatalf("new conversation body = %q; want the raw first placement", got)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("new conversation status = %d", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times for a new conversation", got)
	}

	// No marker (legacy/old node): the session-level target change stays safe.
	b.hub.mu.Lock()
	b.hub.affinity["legacy"] = "node-c"
	b.hub.mu.Unlock()
	resp = send("legacy", nil)
	if got := string(<-nodeDUp.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("legacy body = %q; want a summary", got)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("legacy status = %d", resp.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor called %d times; want 1 for the legacy move", got)
	}
}

// A4-C3 node side: Forward marks only a conversation with no serving, sent or
// moved state.
func TestForwardMarksNewConversation(t *testing.T) {
	var headers []http.Header
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		headers = append(headers, req.Header.Clone())
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.sessions["s1"] = &sessionRecord{
		OwnerHub: "hub-a",
		Served:   map[string]string{"conv1": "node-c"},
		Boot:     r.boot, Epoch: 1,
	}
	send := func(conv string) {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", "s1")
		req.Header.Set("X-Opencode-Session-Id", conv)
		r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub-a")
	}
	send("conv2")
	send("conv1")
	if len(headers) != 2 {
		t.Fatalf("headers captured = %d; want 2", len(headers))
	}
	if headers[0].Get(edge.HeaderNewConversation) != "1" {
		t.Fatal("a new conversation did not set the new-conversation marker")
	}
	if headers[1].Get(edge.HeaderNewConversation) != "" {
		t.Fatal("an existing conversation set the new-conversation marker")
	}
	if headers[1].Get(edge.HeaderServedBy) != "node-c" {
		t.Fatalf("existing conversation hint = %q; want node-c", headers[1].Get(edge.HeaderServedBy))
	}
}

// C2: a session-level Home from an earlier move must not make a new
// conversation under the same affinity look moved.
func TestNewConversationOmitsSessionHome(t *testing.T) {
	var calls int32
	comp := countingCompactorWith(t, &calls, compact.Config{KeepRecent: 8})
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, comp)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	link := &HubLink{ID: b.id, Addr: b.addr, Token: "lb", Fingerprint: b.fp}
	router := NewNodeRouter("laptop", []*HubLink{link}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.sessions["s1"] = &sessionRecord{
		OwnerHub:   "hub-b",
		HomeHub:    "hub-a",
		ServingKey: "node-c",
		Served:     map[string]string{"conv1": "node-c"},
		Moved:      map[string]bool{"conv1": true},
		Boot:       router.boot,
		Epoch:      2,
	}
	sess, err := router.JoinLink(context.Background(), link, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	laptopEdge := newEdge(t, "laptop", laptopUp.srv.URL)
	laptopEdge.SetForwarder(router)
	send := func(conv, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", "s1")
		req.Header.Set("X-Opencode-Session-Id", conv)
		laptopEdge.ServeHTTP(rec, req)
		return rec
	}

	conv2 := `{"model":"m","messages":[{"role":"user","content":"sub-1"},{"role":"user","content":"sub-2"},{"role":"user","content":"sub-3"}]}`
	if rec := send("conv2", conv2); rec.Code != http.StatusOK {
		t.Fatalf("new conversation status = %d; want 200 raw first placement", rec.Code)
	}
	if got := string(<-b.up.bodies); got != conv2 {
		t.Fatalf("new conversation body = %q; want the raw first placement", got)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times for a new conversation", got)
	}

	conv1 := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},` +
		`{"role":"user","content":"d"},{"role":"user","content":"e"},{"role":"user","content":"f"},` +
		`{"role":"user","content":"g"},{"role":"user","content":"tail"}]}`
	if rec := send("conv1", conv1); rec.Code != http.StatusOK {
		t.Fatalf("moved conversation status = %d; want 200 summary", rec.Code)
	}
	if got := string(<-b.up.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("moved conversation body = %q; want a summary", got)
	}
	if got := atomic.LoadInt32(&calls); got < 1 {
		t.Fatalf("compactor calls = %d; want at least the moved conversation", got)
	}
}

// A4-C5: a hub pool-full 429 passes through the node unchanged.
func TestPoolFull429PassesThrough(t *testing.T) {
	var bCalls int
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header: http.Header{
				"Content-Type":      []string{"text/plain"},
				edge.HeaderPoolFull: []string{"1"},
			},
			Body: io.NopCloser(strings.NewReader("every node is out of headroom")),
		}, nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		bCalls++
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.Cache.Put("hub-a", statusAt(0.01, 0.99))
	r.Cache.Put("hub-b", statusAt(0.90, 0.50))
	owner, _, _ := r.Target("s1", "s1", 100, false)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d; want the pool-full 429", rec.Code)
	}
	if bCalls != 0 {
		t.Fatalf("the other hub was called %d times for a pool-full 429", bCalls)
	}
	if rec.Header().Get(edge.HeaderPoolFull) != "" {
		t.Fatal("the pool-full marker reached the client")
	}
	if !strings.Contains(rec.Body.String(), "out of headroom") {
		t.Fatalf("body = %q; want the hub's pool-full text", rec.Body.String())
	}
}

// A4-C5 hub side: the pool-full response carries the internal marker.
func TestHubPoolFullMarksResponse(t *testing.T) {
	b := newHubRig(t, "hub-b", 0.99, 0.01, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, nil)
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d; want 429", resp.StatusCode)
	}
	if resp.Header.Get(edge.HeaderPoolFull) != "1" {
		t.Fatal("the hub did not mark its pool-full 429")
	}
}

// A4-N1: 256+ conversations stay bounded and a served conversation remains
// marked after markAccountChange.
func TestMovedSentCapsKeepServedMarked(t *testing.T) {
	rec := &sessionRecord{Served: map[string]string{}, Sent: map[string]bool{}}
	for i := 0; i < stateCap+50; i++ {
		rec.markSent(fmt.Sprintf("sent-%d", i))
	}
	for i := 0; i < 64; i++ {
		rec.Served[fmt.Sprintf("served-%d", i)] = "hub-a"
	}
	rec.markAccountChange("current", "hub-a")
	if len(rec.Moved) > stateCap || len(rec.MovedOrder) > stateCap {
		t.Fatalf("Moved=%d MovedOrder=%d; want <= %d", len(rec.Moved), len(rec.MovedOrder), stateCap)
	}
	for i := 0; i < 64; i++ {
		if !rec.moved(fmt.Sprintf("served-%d", i)) {
			t.Fatalf("served conversation %d was evicted from Moved", i)
		}
	}
	if len(rec.Sent) > stateCap || len(rec.SentOrder) > stateCap {
		t.Fatalf("Sent=%d SentOrder=%d; want <= %d", len(rec.Sent), len(rec.SentOrder), stateCap)
	}
}

// B4-C1: a wrong-owner 409 or draining 503 retry is a proven first placement
// even though the request was written; a short prompt must stay 200 raw.
func TestProvenFirstRejectionsStayFirstPlacement(t *testing.T) {
	t.Run("409", func(t *testing.T) {
		runProvenFirstShort(t, http.StatusConflict, nil)
	})
	t.Run("draining503", func(t *testing.T) {
		runProvenFirstShort(t, http.StatusServiceUnavailable, http.Header{"Retry-After": []string{"30"}})
	})
}

func runProvenFirstShort(t *testing.T, status int, header http.Header) {
	t.Helper()
	var calls int32
	comp := countingCompactorWith(t, &calls, compact.Config{KeepRecent: 8})
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}}, comp)
	laptopUp := newUpstream(http.StatusOK)
	defer laptopUp.srv.Close()
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		markWrote(req)
		h := http.Header{}
		for k, v := range header {
			h[k] = append([]string(nil), v...)
		}
		h.Set(edge.HeaderNotServed, "1")
		return &http.Response{
			StatusCode: status,
			Header:     h,
			Body:       io.NopCloser(strings.NewReader("rejected")),
		}, nil
	})}
	linkB := &HubLink{ID: b.id, Addr: b.addr, Token: "lb", Fingerprint: b.fp}
	router := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Rnd = func() float64 { return 0 }
	sess, err := router.JoinLink(context.Background(), linkB, HelloInfo{
		ID: "laptop", Role: config.KindNode, KeyID: "laptop", ClusterID: testCluster, SaltFP: "salt-laptop",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	laptopEdge := newEdge(t, "laptop", laptopUp.srv.URL)
	laptopEdge.SetForwarder(router)

	body := `{"model":"m","messages":[{"role":"user","content":"first"},{"role":"user","content":"second"}]}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "s1")
	laptopEdge.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 first placement, not 503", rec.Code)
	}
	if got := string(<-b.up.bodies); got != body {
		t.Fatalf("hub body = %q; want the raw first placement", got)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor called %d times; want 0", got)
	}
}

// B4-C1: a not-served refusal that was written must not be recorded as Sent.
func TestNotServedMarkerDoesNotSetSent(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		markWrote(req)
		return &http.Response{
			StatusCode: http.StatusConflict,
			Header:     http.Header{edge.HeaderNotServed: []string{"1"}},
			Body:       io.NopCloser(strings.NewReader("wrong owner")),
		}, nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	owner, _, _ := r.Target("s1", "s1", 100, false)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 on the retry", rec.Code)
	}
	recSnapshot, _ := r.snapshot("s1")
	if recSnapshot.Sent["s1"] {
		t.Fatal("a not-served refusal marked the conversation sent")
	}
	if recSnapshot.moved("s1") {
		t.Fatal("a not-served refusal marked the conversation moved")
	}
}

// R6-R1: an unmarked 409 or draining 503 may be an old hub/upstream response,
// so it is retried as a move, not a first placement.
func TestUnmarkedFirstRefusalsRetryAsMove(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		header http.Header
	}{
		{"409", http.StatusConflict, nil},
		{"draining503", http.StatusServiceUnavailable, http.Header{"Retry-After": []string{"30"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var home, moved string
			linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				markWrote(req)
				return &http.Response{
					StatusCode: tc.status,
					Header:     tc.header,
					Body:       io.NopCloser(strings.NewReader("unmarked refusal")),
				}, nil
			})}
			linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				home = req.Header.Get(edge.HeaderHome)
				moved = req.Header.Get(edge.HeaderMoved)
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
			})}
			r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
				func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
			r.SessionHeader = "X-Opencode-Session"
			r.Rnd = func() float64 { return 0 }
			owner, _, _ := r.Target("s1", "s1", 100, false)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
			req.Header.Set("X-Opencode-Session", "s1")
			rec := httptest.NewRecorder()
			r.Forward(rec, req, []byte(`{}`), owner)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d; want the retry to succeed", rec.Code)
			}
			if home != "hub-a" || moved != "1" {
				t.Fatalf("retry Home=%q Moved=%q; want hub-a and 1", home, moved)
			}
		})
	}
}

// R6-R1: a stale-epoch 409 is a pre-routing refusal and carries the marker.
func TestStaleEpochMarksNotServed(t *testing.T) {
	h := newHubRig(t, "hub-a", 0.2, 0.8, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}}, nil)
	laptop := startHubSession(t, h.hub, "laptop", "la", http.NotFoundHandler())
	defer laptop.Close()
	if code, err := sessionStatus(laptop, "s1", "boot-2"); err != nil || code != http.StatusOK {
		t.Fatalf("first epoch status = %d, %v; want 200", code, err)
	}
	req, _ := http.NewRequest(http.MethodPost, "http://hub/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	req.Header.Set(edge.HeaderEpoch, "boot-1")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("stale status = %d; want 409", resp.StatusCode)
	}
	if resp.Header.Get(edge.HeaderNotServed) != "1" {
		t.Fatal("stale-epoch 409 did not carry the not-served marker")
	}
}

// R6-C1: a restarted node loses per-conversation state, so its
// new-conversation marker must not evade a known affinity's move.
func TestBootChangeIgnoresNewConversationMarker(t *testing.T) {
	var calls int32
	b := newHubRig(t, "hub-b", 0.9, 0.5, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
		{ID: "node-d", Kind: config.KindNode, Token: "ndb"},
	}, countingCompactor(t, &calls))
	laptop := startHubSession(t, b.hub, "laptop", "lb", http.NotFoundHandler())
	defer laptop.Close()
	nodeDUp := newUpstream(http.StatusOK)
	defer nodeDUp.srv.Close()
	nodeDEdge := newEdge(t, "node-d", nodeDUp.srv.URL)
	nodeDMux := http.NewServeMux()
	nodeDMux.Handle("/status", identityStatusHandler("node-d", config.KindNode, "node-d", 0.01, 0.99, nil))
	nodeDMux.Handle("/", nodeDEdge)
	nodeD := startHubSession(t, b.hub, "node-d", "ndb", nodeDMux)
	defer nodeD.Close()

	b.hub.mu.Lock()
	b.hub.affinity["s1"] = "node-c"
	b.hub.epochs["s1"] = epochRecord{boot: "old-boot", epoch: 5}
	b.hub.mu.Unlock()

	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	send := func(session, epoch string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Opencode-Session", session)
		req.Header.Set(edge.HeaderOwner, "hub-b")
		req.Header.Set(edge.HeaderHome, "hub-b")
		req.Header.Set(edge.HeaderEpoch, epoch)
		req.Header.Set(edge.HeaderNewConversation, "1")
		resp, err := laptop.Transport().RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	resp := send("s1", "new-boot-1")
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("restarted session status = %d; want 200 summary", resp.StatusCode)
	}
	if got := string(<-nodeDUp.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("restarted session body = %q; want a summary without the prefix", got)
	}

	// A later request from the same new boot is still a move.
	resp = send("s1", "new-boot-2")
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("later restarted session status = %d; want 200", resp.StatusCode)
	}
	if got := string(<-nodeDUp.bodies); strings.Contains(got, "PREFIX") || !strings.Contains(got, "THE SUMMARY") {
		t.Fatalf("later restarted body = %q; want a summary", got)
	}

	// A genuinely new session has no affinity and still first-places.
	req, _ := http.NewRequest(http.MethodPost, "http://hub-b/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "fresh")
	req.Header.Set(edge.HeaderOwner, "hub-b")
	req.Header.Set(edge.HeaderHome, "hub-b")
	req.Header.Set(edge.HeaderEpoch, "fresh-boot-1")
	req.Header.Set(edge.HeaderNewConversation, "1")
	resp, err := laptop.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fresh session status = %d; want 200", resp.StatusCode)
	}
	if got := string(<-nodeDUp.bodies); got != body {
		t.Fatalf("fresh session body = %q; want the raw first placement", got)
	}
}

// R6-C2: a pool-full marker is stripped even on a retry response.
func TestPoolFullMarkerStrippedOnRetry(t *testing.T) {
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		markWrote(req)
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("compaction unavailable")),
		}, nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		markWrote(req)
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header: http.Header{
				"Content-Type":      []string{"text/plain"},
				edge.HeaderPoolFull: []string{"1"},
			},
			Body: io.NopCloser(strings.NewReader("every node is out of headroom")),
		}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	owner, _, _ := r.Target("s1", "s1", 100, false)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s1")
	rec := httptest.NewRecorder()
	r.Forward(rec, req, []byte(`{}`), owner)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d; want the retry hub's 429", rec.Code)
	}
	if rec.Header().Get(edge.HeaderPoolFull) != "" {
		t.Fatal("the pool-full marker reached the client on a retry")
	}
	if !strings.Contains(rec.Body.String(), "out of headroom") {
		t.Fatalf("body = %q; want the pool-full text", rec.Body.String())
	}
}

// C3: a marked first refusal must still respect an earlier Sent for the same
// conversation; the current refusal is not proof that no prior attempt served.
func TestMarkedFirstRefusalWithPriorSentMoves(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		header http.Header
	}{
		{"409", http.StatusConflict, nil},
		{"draining503", http.StatusServiceUnavailable, http.Header{"Retry-After": []string{"30"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var home, moved string
			linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				markWrote(req)
				h := http.Header{}
				for k, v := range tc.header {
					h[k] = append([]string(nil), v...)
				}
				h.Set(edge.HeaderNotServed, "1")
				return &http.Response{StatusCode: tc.status, Header: h, Body: io.NopCloser(strings.NewReader("refused"))}, nil
			})}
			linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				home = req.Header.Get(edge.HeaderHome)
				moved = req.Header.Get(edge.HeaderMoved)
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
			})}
			r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.9, health.DefaultPolicy(),
				func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
			r.SessionHeader = "X-Opencode-Session"
			r.Rnd = func() float64 { return 0 }
			r.sessions["s1"] = &sessionRecord{
				OwnerHub: "hub-a",
				Sent:     map[string]bool{"s1": true},
				Boot:     r.boot, Epoch: 1,
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
			req.Header.Set("X-Opencode-Session", "s1")
			rec := httptest.NewRecorder()
			r.Forward(rec, req, []byte(`{}`), "hub-a")
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d; want the retry to succeed", rec.Code)
			}
			if home != "hub-a" || moved != "1" {
				t.Fatalf("retry Home=%q Moved=%q; an earlier Sent must retry as a move", home, moved)
			}
		})
	}
}

func markWrote(req *http.Request) {
	if tr := httptrace.ContextClientTrace(req.Context()); tr != nil && tr.WroteRequest != nil {
		tr.WroteRequest(httptrace.WroteRequestInfo{})
	}
}

func readAll(resp *http.Response) string {
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}
