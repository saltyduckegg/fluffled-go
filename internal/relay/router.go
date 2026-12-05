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

// NodeRouter decides where a session runs.
//
// A new session goes to the node with the highest deadline pressure. During the
// session the router only reconsiders when the context collapses (a compaction,
// which rebuilds the prompt cache anyway) or when the node refuses a request.
type NodeRouter struct {
	Local       string
	Peers       []string
	TargetPct   float64
	Policy      health.Policy
	Cache       *health.Cache
	LocalStatus func(ctx context.Context) (health.Status, bool)
	PeerStatus  func(ctx context.Context, id string) (health.Status, bool)
	// Rnd is the dice, injectable for tests.
	Rnd func() float64

	tr *http.Transport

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
	return &NodeRouter{
		Local:       local,
		Peers:       peers,
		TargetPct:   target,
		Policy:      policy,
		Cache:       health.NewCache(20 * time.Minute),
		LocalStatus: localStatus,
		PeerStatus:  peerStatus,
		tr:          sess.Transport(),
		affinity:    map[string]string{},
		home:        map[string]string{},
		lastTokens:  map[string]int{},
	}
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

// bestNode is the node with the highest deadline pressure that can still serve.
func (r *NodeRouter) bestNode(ctx context.Context) string {
	now := time.Now()
	best, bestPace := r.Local, -1.0
	ids := append([]string{r.Local}, r.Peers...)
	for _, id := range ids {
		s, ok := r.statusOf(ctx, id)
		if !ok {
			log.Printf("router: %s status unavailable", id)
			continue
		}
		p := health.Pace(s, r.TargetPct, now)
		log.Printf("router: %s month=%.0f%% reset=%s pace=%.4f headroom=%.2f", id, s.MonthlyPct*100, s.ResetAt.Format("2006-01-02"), p, s.Headroom)
		if !health.Usable(s, 0.02) {
			continue
		}
		if p > bestPace {
			best, bestPace = id, p
		}
	}
	return best
}

// maybeMove picks one peer at random and rolls the dice.
func (r *NodeRouter) maybeMove(ctx context.Context, session, cur string) (string, bool) {
	if len(r.Peers) == 0 {
		return "", false
	}
	peer := r.Peers[rand.IntN(len(r.Peers))]
	if peer == cur {
		return "", false
	}

	now := time.Now()
	ps, ok := r.statusOf(ctx, peer)
	if !ok || !health.Usable(ps, 0.02) {
		return "", false
	}
	ls, ok := r.statusOf(ctx, cur)
	if !ok {
		return "", false
	}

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
		return "", false
	}
	return peer, true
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
		best := r.bestNode(ctx)
		r.mu.Lock()
		r.affinity[affinity] = best
		r.home[affinity] = best
		r.noteTokensLocked(conversation, tokens)
		r.mu.Unlock()
		log.Printf("router: session %s starts on %s", short(affinity), best)
		if best == r.Local {
			return "", false
		}
		return best, false
	}

	// A collapse in the context is a compaction: the cache is being rebuilt
	// anyway, so this is the cheapest moment to move. The comparison is per
	// conversation: a subagent's short prompt is not a collapse of its parent.
	if last > 0 && tokens*2 < last {
		if peer, moved := r.maybeMove(ctx, affinity, cur); moved {
			r.mu.Lock()
			r.affinity[affinity] = peer
			r.noteTokensLocked(conversation, tokens)
			r.mu.Unlock()
			log.Printf("router: session %s compacted, moves to %s", short(affinity), peer)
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
	if peer, moved := r.maybeMove(ctx, session, r.Local); moved {
		r.mu.Lock()
		r.affinity[session] = peer
		r.mu.Unlock()
		log.Printf("router: session %s failed over to %s", short(session), peer)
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
func (r *NodeRouter) Forward(w http.ResponseWriter, req *http.Request, body []byte, peer string) bool {
	out, err := http.NewRequestWithContext(req.Context(), req.Method, "http://"+peer+req.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return true
	}
	copyHeader(out.Header, req.Header)
	out.Header.Set(legacyRelay, "1")
	out.Header.Del(edge.LegacyHeaderForwarded)
	out.Header.Del("Authorization")
	edge.StripHopByHop(out.Header)

	resp, err := r.tr.RoundTrip(out)
	if err != nil {
		log.Printf("router: hub unreachable: %v", err)
		http.Error(w, "hub unreachable", http.StatusBadGateway)
		return true
	}
	log.Printf("router: %s answered %d", peer, resp.StatusCode)
	writeResponse(w, resp)
	return true
}

func short(s string) string {
	if len(s) <= 8 {
		return s
	}
	return s[:8]
}
