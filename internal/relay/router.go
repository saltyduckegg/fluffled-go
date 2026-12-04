package relay

import (
	"bytes"
	"context"
	"log"
	"net/http"
	"sync"

	"github.com/lizz/Trinitydeepseek1017/internal/edge"
	"github.com/lizz/Trinitydeepseek1017/internal/health"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
)

// NodeRouter decides where a session runs and moves it when the odds favour a
// move.
//
// A session that is already remote stays there: only the node it is on can move
// it again. This is what keeps a recovered host from pulling work back.
type NodeRouter struct {
	Local         string
	Peers         []string
	Decider       *health.Decider
	LocalHeadroom func(ctx context.Context) (float64, bool)

	tr *http.Transport

	mu       sync.Mutex
	affinity map[string]string
}

func NewNodeRouter(local string, peers []string, d *health.Decider, sess *tunnel.Session, headroom func(context.Context) (float64, bool)) *NodeRouter {
	return &NodeRouter{
		Local:         local,
		Peers:         peers,
		Decider:       d,
		LocalHeadroom: headroom,
		tr:            sess.Transport(),
		affinity:      map[string]string{},
	}
}

// Target is where a session belongs right now; "" means this node.
func (r *NodeRouter) Target(session string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n, ok := r.affinity[session]; ok && n != r.Local {
		return n
	}
	return ""
}

// Failover is called after a 429. It may move the session and return the peer.
func (r *NodeRouter) Failover(ctx context.Context, session string) string {
	r.mu.Lock()
	cur := r.affinity[session]
	r.mu.Unlock()

	// Already remote: the node it runs on decides, not us.
	if cur != "" && cur != r.Local {
		return ""
	}

	local, ok := r.LocalHeadroom(ctx)
	if !ok {
		return ""
	}

	peer, moved := r.Decider.Decide(ctx, session, r.Peers, local)
	if !moved {
		log.Printf("router: session %s stays (headroom %.2f)", short(session), local)
		return ""
	}

	r.mu.Lock()
	r.affinity[session] = peer
	r.mu.Unlock()
	log.Printf("router: session %s moves to %s (headroom %.2f)", short(session), peer, local)
	return peer
}

// Forward sends the request to a peer through the hub.
func (r *NodeRouter) Forward(w http.ResponseWriter, req *http.Request, body []byte, peer string) bool {
	out, err := http.NewRequestWithContext(req.Context(), req.Method, "http://"+peer+req.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return true
	}
	copyHeader(out.Header, req.Header)
	out.Header.Set(edge.HeaderRelay, "1")
	out.Header.Set("X-Trinity-Prefer", peer)
	out.Header.Del(edge.HeaderForwarded)
	out.Header.Del("Authorization")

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
