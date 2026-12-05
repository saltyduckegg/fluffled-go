// Package relay moves requests between nodes.
//
// A node with no headroom asks the hub to route the request; the hub uses its
// own key or hands it to another node. Either way the request travels at most
// one hop, so two nodes hitting their limits at once cannot bounce a request
// back and forth.
package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/compact"
	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

// Hub routes requests for its nodes.
type Hub struct {
	edge       *edge.Edge
	spillBelow float64
	status     func(context.Context) (health.Status, bool)
	targetPct  float64

	mu        sync.Mutex
	tokens    map[string]string // token -> node id
	links     map[string]*link  // node id -> session
	bySession map[*tunnel.Session]string
	priority  []string
	affinity  map[string]string // session -> node id, "" is the hub
	order     []string          // sessions in the order they were first seen
	cached    map[string]statusEntry
	compactor *compact.Manager
	// Status answers a node's request for this hub's headroom.
	Status http.Handler
}

const (
	// statusTTL is how long a peer's status is reused.
	statusTTL = 20 * time.Minute
	// affinityCap bounds the session table so it cannot grow without limit.
	affinityCap = 8192
)

type statusEntry struct {
	s  health.Status
	at time.Time
}

type link struct {
	sess *tunnel.Session
	tr   http.RoundTripper
}

// poolNode is one account's status in the hub's placement pool.
type poolNode struct {
	ID       string    `json:"id"`
	Monthly  int       `json:"monthlyPct"`
	ResetsAt time.Time `json:"resetsAt"`
	Headroom float64   `json:"headroom"`
	Pace     float64   `json:"pace"`
	Usable   bool      `json:"usable"`
}

func NewHub(e *edge.Edge, peers []config.Peer, spillBelow float64, status func(context.Context) (health.Status, bool), targetPct float64, compactor *compact.Manager) *Hub {
	h := &Hub{
		edge:       e,
		spillBelow: spillBelow,
		status:     status,
		targetPct:  targetPct,
		tokens:     map[string]string{},
		links:      map[string]*link{},
		bySession:  map[*tunnel.Session]string{},
		affinity:   map[string]string{},
		cached:     map[string]statusEntry{},
		compactor:  compactor,
	}
	for _, p := range peers {
		h.tokens[p.Token] = p.ID
		h.priority = append(h.priority, p.ID)
	}
	return h
}

// statusOf reads a node's status, reusing a copy from the last twenty minutes.
// "" means this hub.
func (h *Hub) statusOf(ctx context.Context, id string) (health.Status, bool) {
	h.mu.Lock()
	e, ok := h.cached[id]
	h.mu.Unlock()
	if ok && time.Since(e.at) < statusTTL {
		return e.s, true
	}

	s, ok := h.fetchStatus(ctx, id)
	if !ok {
		return health.Status{}, false
	}
	h.mu.Lock()
	h.cached[id] = statusEntry{s: s, at: time.Now()}
	h.mu.Unlock()
	return s, true
}

func (h *Hub) fetchStatus(ctx context.Context, id string) (health.Status, bool) {
	if id == "" {
		return h.status(ctx)
	}
	h.mu.Lock()
	l := h.links[id]
	h.mu.Unlock()
	if l == nil {
		return health.Status{}, false
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+id+"/status", nil)
	if err != nil {
		return health.Status{}, false
	}
	resp, err := l.tr.RoundTrip(req)
	if err != nil {
		log.Printf("hub: status %s: %v", id, err)
		return health.Status{}, false
	}
	defer resp.Body.Close()

	var v struct {
		OK       bool    `json:"ok"`
		Headroom float64 `json:"headroom"`
		Windows  struct {
			Monthly struct {
				Percent  int       `json:"percent"`
				ResetsAt time.Time `json:"resetsAt"`
			} `json:"monthly"`
		} `json:"windows"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		return health.Status{}, false
	}
	if !v.OK {
		return health.Status{}, false
	}
	return health.Status{
		MonthlyPct: float64(v.Windows.Monthly.Percent) / 100,
		ResetAt:    v.Windows.Monthly.ResetsAt,
		Headroom:   v.Headroom,
	}, true
}

// pool answers a node with every account this hub can place a request on,
// the hub's own key included and the asking node left out: it already knows
// its own status. A node uses this to compare itself with the accounts that
// may really serve it, not with the hub's key alone.
func (h *Hub) pool(w http.ResponseWriter, r *http.Request, source string) {
	now := time.Now()

	h.mu.Lock()
	ids := append([]string{""}, h.priority...)
	h.mu.Unlock()

	nodes := make([]poolNode, 0, len(ids))
	for _, id := range ids {
		if source != "" && id == source {
			continue
		}
		s, ok := h.statusOf(r.Context(), id)
		if !ok {
			continue
		}
		name := id
		if name == "" {
			name = "hub"
		}
		nodes = append(nodes, poolNode{
			ID:       name,
			Monthly:  int(s.MonthlyPct * 100),
			ResetsAt: s.ResetAt,
			Headroom: s.Headroom,
			Pace:     health.Pace(s, h.targetPct, now),
			Usable:   health.Usable(s, 0.02),
		})
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(struct {
		OK    bool       `json:"ok"`
		Nodes []poolNode `json:"nodes"`
	}{OK: true, Nodes: nodes})
}

// StatusHandler serves the hub's own status, and the whole placement pool
// when the request asks for ?pool=1&source=<id>. It lives on /status so an old
// hub, which already answers that path, never routes the probe upstream as a
// relay request: an old hub simply returns its usual status and the node falls
// back to comparing the gateway alone.
func (h *Hub) StatusHandler(status http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("pool") == "1" {
			h.pool(w, r, r.URL.Query().Get("source"))
			return
		}
		status.ServeHTTP(w, r)
	})
}

// bestNode picks the node that most needs traffic, the hub included.
func (h *Hub) bestNode(ctx context.Context) (string, bool) {
	return h.bestNodeExcept(ctx, "")
}

// bestNodeExcept is bestNode without skip. A session that a node is moving
// away from must not be placed back on that node, even if its cached status
// still looks usable.
func (h *Hub) bestNodeExcept(ctx context.Context, skip string) (string, bool) {
	now := time.Now()
	best, bestPace := "", -1.0

	h.mu.Lock()
	ids := append([]string{""}, h.priority...)
	h.mu.Unlock()

	for _, id := range ids {
		// "" is the hub itself and also means "skip nothing"; a moved session
		// always comes from a named node, so this is unambiguous.
		if skip != "" && id == skip {
			continue
		}
		s, ok := h.statusOf(ctx, id)
		if !ok || !health.Usable(s, 0.02) {
			continue
		}
		p := health.Pace(s, h.targetPct, now)
		if p > bestPace {
			best, bestPace = id, p
		}
	}
	return best, bestPace >= 0
}

// targetFor keeps a session where it is while that node has room, and places a
// new one on the node with the highest pace.
func (h *Hub) targetFor(ctx context.Context, session string) (string, bool) {
	h.mu.Lock()
	cur, known := h.affinity[session]
	h.mu.Unlock()
	if known {
		if s, ok := h.statusOf(ctx, cur); ok && health.Usable(s, 0.02) {
			return cur, true
		}
	}

	best, ok := h.bestNode(ctx)
	if !ok {
		return "", false
	}
	h.remember(session, best)
	return best, true
}

func (h *Hub) remember(session, node string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.affinity[session]; !ok {
		h.order = append(h.order, session)
		if len(h.order) > affinityCap {
			oldest := h.order[0]
			h.order = h.order[1:]
			delete(h.affinity, oldest)
		}
	}
	h.affinity[session] = node
}

func (h *Hub) forget(session string) {
	h.mu.Lock()
	delete(h.affinity, session)
	h.mu.Unlock()
}

// prepare returns the body to send to the account that will serve the request.
// A move off another account is summarized first; a session that already has a
// summary keeps it on later turns, while any other arrival, such as a model
// switched by hand, keeps its full prefix.
func (h *Hub) prepare(w http.ResponseWriter, r *http.Request, conversation string, body []byte, moved bool) ([]byte, bool) {
	if h.compactor == nil {
		return body, true
	}
	next, err := h.compactor.Prepare(r.Context(), conversation, body, moved)
	switch {
	case errors.Is(err, compact.ErrQuota):
		// A summary is an optimization, not a gate: when the plan is low, keep
		// the user's request moving instead of turning it into a 429.
		log.Printf("hub: compaction skipped, token plan is low; forwarding the original")
		return body, true
	case errors.Is(err, compact.ErrBadRequest):
		log.Printf("hub: bad request body: %v", err)
		http.Error(w, "malformed request body", http.StatusBadRequest)
	case err != nil:
		log.Printf("hub: compaction failed: %v; forwarding the original", err)
		return body, true
	default:
		return next, true
	}
	return nil, false
}

// ServeSession handles one node's tunnel until it closes.
func (h *Hub) ServeSession(sess *tunnel.Session) error {
	defer func() {
		h.mu.Lock()
		delete(h.bySession, sess)
		h.mu.Unlock()
	}()
	return sess.Serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.serve(w, r, sess)
	}))
}

func (h *Hub) serve(w http.ResponseWriter, r *http.Request, sess *tunnel.Session) {
	switch {
	case r.URL.Path == "/hello":
		h.hello(w, r, sess)
	case r.URL.Path == "/status" && h.Status != nil:
		h.Status.ServeHTTP(w, r)
	default:
		// Everything else that arrives over a node's tunnel is a relay request.
		// The tunnel is the authenticated source, so no source header is needed.
		h.route(w, r, sess)
	}
}

// sourceOf returns the node id that owns a tunnel, or "" before /hello.
func (h *Hub) sourceOf(sess *tunnel.Session) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.bySession[sess]
}

type hello struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

func (h *Hub) hello(w http.ResponseWriter, r *http.Request, sess *tunnel.Session) {
	var msg hello
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&msg); err != nil {
		http.Error(w, "bad hello", http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	want, known := h.tokens[msg.Token]
	h.mu.Unlock()
	if !known || want != msg.ID {
		log.Printf("hub: rejected hello from %q", msg.ID)
		http.Error(w, "unknown node or token", http.StatusUnauthorized)
		return
	}

	h.mu.Lock()
	h.links[msg.ID] = &link{sess: sess, tr: sess.Transport()}
	h.bySession[sess] = msg.ID
	h.mu.Unlock()

	log.Printf("hub: node %q connected", msg.ID)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"id": msg.ID})
}

// route sends a relayed request to the node that most needs the traffic. A
// session keeps the node it was placed on while that node has room. A quota
// move is different: the session leaves its current node, so the hub forgets
// the old affinity and places it again without that node.
func (h *Hub) route(w http.ResponseWriter, r *http.Request, sess *tunnel.Session) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.Header.Del("Authorization")
	r.Header.Del(legacyRelay)
	conversation := edge.Conversation(r.Header, h.edge.SessionHeader())

	// A request may arrive from an older node that still forwards the
	// originating client's identity. Replace it before this hub routes to a
	// peer; the peer will present its own identity at its final egress.
	h.edge.ApplyClientIdentity(r.Header)
	session := r.Header.Get(h.edge.SessionHeader())
	moved := edge.Moved(r.Header)
	source := h.sourceOf(sess)

	var target string
	var ok bool
	if moved {
		h.forget(session)
		target, ok = h.bestNodeExcept(r.Context(), source)
		if ok {
			h.remember(session, target)
		}
	} else {
		target, ok = h.targetFor(r.Context(), session)
	}
	if !ok {
		http.Error(w, "every node is out of headroom", http.StatusTooManyRequests)
		return
	}
	if target == "" {
		h.serveHere(w, r, session, conversation, body)
		return
	}
	if h.servePeer(w, r, session, conversation, body, target) {
		return
	}

	// The peer did not answer: forget it and fall back once.
	h.forget(session)
	if s, ok := h.statusOf(r.Context(), ""); ok && s.Headroom > h.spillBelow {
		h.serveHere(w, r, session, conversation, body)
		return
	}
	http.Error(w, "every node is out of headroom", http.StatusTooManyRequests)
}

// serveHere sends the request upstream with this hub's own key.
func (h *Hub) serveHere(w http.ResponseWriter, r *http.Request, session, conversation string, body []byte) {
	moved := edge.Moved(r.Header)
	next, ok := h.prepare(w, r, conversation, body, moved)
	if !ok {
		return
	}
	clone := r.Clone(tunnel.WithRelayed(r.Context()))
	clone.Body = io.NopCloser(bytes.NewReader(next))
	clone.Header = r.Header.Clone()
	clone.Header.Del(edge.HeaderMoved)
	clone.Header.Del(edge.LegacyHeaderMoved)
	h.edge.ServeHTTP(w, clone)
}

// servePeer hands the request to another node. A quota move is summarized so
// the peer never receives the original prefix; a first placement is not.
func (h *Hub) servePeer(w http.ResponseWriter, r *http.Request, session, conversation string, body []byte, id string) bool {
	h.mu.Lock()
	l := h.links[id]
	h.mu.Unlock()
	if l == nil {
		return false
	}
	h.edge.ApplyClientIdentity(r.Header)

	// Only a quota move is summarized. A new session placed on a peer for the
	// first time keeps its full prefix; no account has seen it yet.
	next, ok := h.prepare(w, r, conversation, body, edge.Moved(r.Header))
	if !ok {
		return true
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+id+r.URL.RequestURI(), bytes.NewReader(next))
	if err != nil {
		return false
	}
	copyHeader(req.Header, r.Header)
	req.Header.Del(edge.HeaderMoved)
	req.Header.Del(edge.LegacyHeaderMoved)
	// The new peer reads the tunnel mark; the legacy header keeps an old peer
	// from trying to move the request again.
	req.Header.Set(edge.LegacyHeaderForwarded, "1")
	edge.StripHopByHop(req.Header)

	resp, err := l.tr.RoundTrip(req)
	if err != nil {
		log.Printf("hub: node %q unreachable: %v", id, err)
		return false
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		_ = resp.Body.Close()
		log.Printf("hub: node %q is rate limited", id)
		return false
	}
	log.Printf("hub: relayed to %q -> %d", id, resp.StatusCode)
	writeResponse(w, resp)
	return true
}

func copyHeader(dst, src http.Header) {
	for k, vv := range src {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
}

func writeResponse(w http.ResponseWriter, resp *http.Response) {
	defer resp.Body.Close()
	copyHeader(w.Header(), resp.Header)
	edge.StripHopByHop(w.Header())
	w.WriteHeader(resp.StatusCode)

	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32*1024)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if err != nil {
			return
		}
	}
}
