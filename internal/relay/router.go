package relay

import (
	"bytes"
	"context"
	"log"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

// PoolNode is one account a hub can place a request on.
type PoolNode struct {
	ID     string
	Status health.Status
}

// NodeRouter decides where a session runs.
//
// A new session goes to the node with the highest deadline pressure. During the
// session the router only reconsiders when the context collapses (a compaction,
// which rebuilds the prompt cache anyway) or when the node refuses a request.
type NodeRouter struct {
	Local     string
	Peers     []string
	TargetPct float64
	Policy    health.Policy
	Cache     *health.Cache
	// LocalStatus reads this node's own allowance.
	LocalStatus func(ctx context.Context) (health.Status, bool)
	// PeerStatus reads one legacy peer's allowance. It is the fallback when
	// PoolStatus is nil or the hub does not answer with its pool.
	PeerStatus func(ctx context.Context, id string) (health.Status, bool)
	// PoolStatus reads every account the hub can place on. A hub that serves
	// several nodes exposes the whole pool, so the comparison here is between
	// this node and the accounts that may really serve the request, not just
	// the hub's own key.
	PoolStatus func(ctx context.Context) ([]PoolNode, bool)
	// Rnd is the dice, injectable for tests.
	Rnd func() float64

	tr http.RoundTripper

	mu         sync.Mutex
	affinity   map[string]string
	home       map[string]string
	lastTokens map[string]int
	lastOrder  []string // conversations in the order lastTokens first saw them
}

// lastTokensCap bounds the per-conversation baseline map. Subagents add one
// conversation each, so it would otherwise grow for the life of the tunnel.
const lastTokensCap = 8192

func NewNodeRouter(local string, peers []string, target float64, policy health.Policy, sess *tunnel.Session, localStatus func(context.Context) (health.Status, bool), peerStatus func(context.Context, string) (health.Status, bool)) *NodeRouter {
	r := &NodeRouter{
		Local:       local,
		Peers:       peers,
		TargetPct:   target,
		Policy:      policy,
		Cache:       health.NewCache(20 * time.Minute),
		LocalStatus: localStatus,
		PeerStatus:  peerStatus,
		affinity:    map[string]string{},
		home:        map[string]string{},
		lastTokens:  map[string]int{},
	}
	if sess != nil {
		r.tr = sess.Transport()
	}
	return r
}

func (r *NodeRouter) statusOf(ctx context.Context, id string) (health.Status, bool) {
	now := time.Now()
	if s, ok := r.Cache.Get(id, now); ok {
		return s, true
	}
	var s health.Status
	var ok bool
	if id == r.Local {
		s, ok = r.LocalStatus(ctx)
	} else {
		s, ok = r.PeerStatus(ctx, id)
	}
	if !ok {
		return health.Status{}, false
	}
	s.At = now
	r.Cache.Put(id, s)
	return s, true
}

// poolOf returns the accounts to compare for a placement. The hub's pool
// replaces the single legacy peer when it answers; an old hub still works
// through PeerStatus.
func (r *NodeRouter) poolOf(ctx context.Context) ([]PoolNode, bool) {
	if r.PoolStatus != nil {
		if nodes, ok := r.PoolStatus(ctx); ok && len(nodes) > 0 {
			return nodes, true
		}
	}
	var nodes []PoolNode
	for _, id := range r.Peers {
		s, ok := r.statusOf(ctx, id)
		if !ok {
			continue
		}
		nodes = append(nodes, PoolNode{ID: id, Status: s})
	}
	return nodes, len(nodes) > 0
}

// gatewayFor maps a pool node to the host to forward through. Every pool node
// behind the hub is reached through the hub tunnel; a legacy peer is its own
// host.
func (r *NodeRouter) gatewayFor(node string) string {
	if node == r.Local {
		return r.Local
	}
	for _, p := range r.Peers {
		if p == node {
			return node
		}
	}
	return "hub"
}

// bestNode returns where to forward ("" or this node) and the account expected
// to serve the request, for the log.
func (r *NodeRouter) bestNode(ctx context.Context) (gateway, node string) {
	now := time.Now()
	gateway, node = r.Local, r.Local
	bestPace := -1.0

	if s, ok := r.statusOf(ctx, r.Local); ok {
		p := health.Pace(s, r.TargetPct, now)
		log.Printf("router: %s month=%.0f%% reset=%s pace=%.4f headroom=%.2f", r.Local, s.MonthlyPct*100, s.ResetAt.Format("2006-01-02"), p, s.Headroom)
		if health.Usable(s, 0.02) {
			bestPace = p
		}
	} else {
		log.Printf("router: %s status unavailable", r.Local)
	}

	pool, ok := r.poolOf(ctx)
	if !ok {
		return gateway, node
	}
	for _, n := range pool {
		if n.ID == r.Local {
			continue
		}
		s := n.Status
		p := health.Pace(s, r.TargetPct, now)
		log.Printf("router: pool %s month=%.0f%% reset=%s pace=%.4f headroom=%.2f", n.ID, s.MonthlyPct*100, s.ResetAt.Format("2006-01-02"), p, s.Headroom)
		if !health.Usable(s, 0.02) {
			continue
		}
		if p > bestPace {
			gateway, node, bestPace = r.gatewayFor(n.ID), n.ID, p
		}
	}
	return gateway, node
}

// bestPool returns the gateway, the pool node expected to serve, and its
// status, choosing the usable node with the highest pace.
func (r *NodeRouter) bestPool(ctx context.Context) (gateway, node string, s health.Status, ok bool) {
	now := time.Now()
	pool, found := r.poolOf(ctx)
	if !found {
		return "", "", health.Status{}, false
	}
	bestPace := -1.0
	for _, n := range pool {
		if n.ID == r.Local || !health.Usable(n.Status, 0.02) {
			continue
		}
		p := health.Pace(n.Status, r.TargetPct, now)
		if p > bestPace {
			gateway, node, s, bestPace = r.gatewayFor(n.ID), n.ID, n.Status, p
		}
	}
	return gateway, node, s, bestPace >= 0
}

// maybeMove decides whether a local session should spill to the hub pool. A
// session already on the hub is left there: the hub owns its placement.
func (r *NodeRouter) maybeMove(ctx context.Context, session, cur string) (peer, node string, moved bool) {
	if cur != r.Local {
		return "", "", false
	}
	peer, node, ps, ok := r.bestPool(ctx)
	if !ok || peer == cur {
		return "", "", false
	}

	ls, ok := r.statusOf(ctx, cur)
	if !ok {
		return "", "", false
	}
	now := time.Now()

	r.mu.Lock()
	home := r.home[session]
	r.mu.Unlock()

	lp := health.Pace(ls, r.TargetPct, now)
	pp := health.Pace(ps, r.TargetPct, now)
	rnd := rand.Float64
	if r.Rnd != nil {
		rnd = r.Rnd
	}
	if !health.ShouldMove(lp, pp, peer == home, cur == home, r.Policy, rnd()) {
		return "", "", false
	}
	return peer, node, true
}

// Target is where a session should go now; "" means this node. affinity is the
// account key that a session and its subagents share; conversation is the one
// conversation whose context growth is tracked. moved is true when an existing
// session is being moved off the account that served it, the case where the
// prompt must be summarized first.
func (r *NodeRouter) Target(affinity, conversation string, tokens int) (peer string, moved bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	r.mu.Lock()
	cur, exists := r.affinity[affinity]
	last := r.lastTokens[conversation]
	r.mu.Unlock()

	if !exists {
		gateway, node := r.bestNode(ctx)
		r.mu.Lock()
		r.affinity[affinity] = gateway
		r.home[affinity] = gateway
		r.noteTokensLocked(conversation, tokens)
		r.mu.Unlock()
		log.Printf("router: session %s starts on %s", short(affinity), place(gateway, node))
		if gateway == r.Local {
			return "", false
		}
		return gateway, false
	}

	// A collapse in the context is a compaction: the cache is being rebuilt
	// anyway, so this is the cheapest moment to move. The comparison is per
	// conversation: a subagent's short prompt is not a collapse of its parent.
	if last > 0 && tokens*2 < last {
		if peer, node, moved := r.maybeMove(ctx, affinity, cur); moved {
			r.mu.Lock()
			r.affinity[affinity] = peer
			r.noteTokensLocked(conversation, tokens)
			r.mu.Unlock()
			log.Printf("router: session %s compacted, moves to %s", short(affinity), place(peer, node))
			if peer == r.Local {
				return "", true
			}
			return peer, true
		}
	}

	r.mu.Lock()
	r.noteTokensLocked(conversation, tokens)
	r.mu.Unlock()

	if cur == r.Local {
		return "", false
	}
	return cur, false
}

// noteTokensLocked records a conversation's context size and evicts the oldest
// baseline once the map is full. The caller holds r.mu.
func (r *NodeRouter) noteTokensLocked(conversation string, tokens int) {
	if _, ok := r.lastTokens[conversation]; !ok {
		r.lastOrder = append(r.lastOrder, conversation)
		if len(r.lastOrder) > lastTokensCap {
			oldest := r.lastOrder[0]
			r.lastOrder = r.lastOrder[1:]
			delete(r.lastTokens, oldest)
		}
	}
	r.lastTokens[conversation] = tokens
}

// Failover is called after a 429 that is not the burst limiter: the plan is
// spent, so the session may move to another account.
func (r *NodeRouter) Failover(ctx context.Context, session string) string {
	r.mu.Lock()
	cur := r.affinity[session]
	r.mu.Unlock()
	if cur != "" && cur != r.Local {
		return "" // the node it runs on decides
	}
	if peer, node, moved := r.maybeMove(ctx, session, r.Local); moved {
		r.mu.Lock()
		r.affinity[session] = peer
		r.mu.Unlock()
		log.Printf("router: session %s failed over to %s", short(session), place(peer, node))
		if peer == r.Local {
			return ""
		}
		return peer
	}
	return ""
}

// legacyRelay asks an old hub to route this request. A new hub routes every
// non-control tunnel request anyway, so remove this once every hub is upgraded.
const legacyRelay = "X-Trinity-Relay"

// Forward sends the request to the hub, which decides which node serves it.
// The response says which node really served it, so this log never names the
// gateway as the account that spent the allowance.
func (r *NodeRouter) Forward(w http.ResponseWriter, req *http.Request, body []byte, peer string) bool {
	out, err := http.NewRequestWithContext(req.Context(), req.Method, "http://"+peer+req.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return true
	}
	copyHeader(out.Header, req.Header)
	out.Header.Set(legacyRelay, "1")
	out.Header.Set(edge.HeaderWantServedBy, "1")
	out.Header.Del(edge.LegacyHeaderForwarded)
	out.Header.Del("Authorization")
	edge.StripHopByHop(out.Header)

	resp, err := r.tr.RoundTrip(out)
	if err != nil {
		log.Printf("router: hub unreachable: %v", err)
		http.Error(w, "hub unreachable", http.StatusBadGateway)
		return true
	}
	servedBy := resp.Header.Get(edge.HeaderServedBy)
	resp.Header.Del(edge.HeaderServedBy)
	if servedBy != "" && servedBy != peer {
		log.Printf("router: %s -> %s -> %s answered %d", r.Local, peer, servedBy, resp.StatusCode)
	} else if servedBy != "" {
		log.Printf("router: %s answered %d", servedBy, resp.StatusCode)
	} else {
		log.Printf("router: %s answered %d", peer, resp.StatusCode)
	}
	writeResponse(w, resp)
	return true
}

// place formats a gateway and the account expected to serve for the log.
func place(gateway, node string) string {
	if gateway == "" || node == "" || gateway == node {
		return node
	}
	return gateway + " -> " + node
}

func short(s string) string {
	if len(s) <= 8 {
		return s
	}
	return s[:8]
}
