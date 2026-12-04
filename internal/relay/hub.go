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

	"github.com/lizz/Trinitydeepseek1017/internal/compact"
	"github.com/lizz/Trinitydeepseek1017/internal/config"
	"github.com/lizz/Trinitydeepseek1017/internal/edge"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
)

// Hub routes requests for its nodes.
type Hub struct {
	edge       *edge.Edge
	spillBelow float64
	headroom   func(context.Context) (float64, bool)

	mu        sync.Mutex
	tokens    map[string]string // token -> node id
	links     map[string]*link  // node id -> session
	priority  []string
	compactor *compact.Manager
	// Status answers a node's request for this hub's headroom.
	Status http.Handler
}

type link struct {
	sess *tunnel.Session
	tr   *http.Transport
}

func NewHub(e *edge.Edge, peers []config.Peer, spillBelow float64, headroom func(context.Context) (float64, bool), compactor *compact.Manager) *Hub {
	h := &Hub{
		edge:       e,
		spillBelow: spillBelow,
		headroom:   headroom,
		tokens:     map[string]string{},
		links:      map[string]*link{},
		compactor:  compactor,
	}
	for _, p := range peers {
		h.tokens[p.Token] = p.ID
		h.priority = append(h.priority, p.ID)
	}
	return h
}

// prepare returns the body to send to the account that will serve the request.
// A move off another account is summarized first; a session that already has a
// summary keeps it on later turns, while any other arrival, such as a model
// switched by hand, keeps its full prefix.
func (h *Hub) prepare(w http.ResponseWriter, r *http.Request, session string, body []byte, moved bool) ([]byte, bool) {
	if h.compactor == nil {
		return body, true
	}
	next, err := h.compactor.Prepare(r.Context(), session, body, moved)
	switch {
	case errors.Is(err, compact.ErrQuota):
		log.Printf("hub: compaction skipped, token plan is low")
		http.Error(w, "compaction skipped: MiniMax plan is low; refusing to forward the original", http.StatusTooManyRequests)
	case errors.Is(err, compact.ErrBadRequest):
		log.Printf("hub: bad request body: %v", err)
		http.Error(w, "malformed request body", http.StatusBadRequest)
	case err != nil:
		log.Printf("hub: compaction failed: %v", err)
		http.Error(w, "compaction failed; refusing to forward the original", http.StatusBadGateway)
	default:
		return next, true
	}
	return nil, false
}

// ServeSession handles one node's tunnel until it closes.
func (h *Hub) ServeSession(sess *tunnel.Session) error {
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
	case r.Header.Get(edge.HeaderRelay) == "1":
		h.route(w, r)
	default:
		h.edge.ServeHTTP(w, r)
	}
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
	h.mu.Unlock()

	log.Printf("hub: node %q connected", msg.ID)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"id": msg.ID})
}

// route sends a relayed request to the first node with room, the hub included.
func (h *Hub) route(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.Header.Del(edge.HeaderRelay)
	r.Header.Del("Authorization")
	session := r.Header.Get("X-Opencode-Session")

	// The hub itself first: it is the lowest-latency egress for a cloud node.
	if hr, ok := h.headroom(r.Context()); ok && hr > h.spillBelow {
		moved := r.Header.Get(edge.HeaderMoved) == "1"
		next, ok := h.prepare(w, r, session, body, moved)
		if !ok {
			return
		}
		clone := r.Clone(r.Context())
		clone.Body = io.NopCloser(bytes.NewReader(next))
		clone.Header = r.Header.Clone()
		clone.Header.Set(edge.HeaderForwarded, "1")
		h.edge.ServeHTTP(w, clone)
		return
	}

	h.mu.Lock()
	ids := append([]string(nil), h.priority...)
	h.mu.Unlock()

	for _, id := range ids {
		h.mu.Lock()
		l := h.links[id]
		h.mu.Unlock()
		if l == nil {
			continue
		}

		// Handing the session to a peer is a move: the peer gets a summary.
		next, ok := h.prepare(w, r, session, body, true)
		if !ok {
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+id+r.URL.RequestURI(), bytes.NewReader(next))
		if err != nil {
			continue
		}
		copyHeader(req.Header, r.Header)
		req.Header.Set(edge.HeaderForwarded, "1")
		edge.StripHopByHop(req.Header)

		resp, err := l.tr.RoundTrip(req)
		if err != nil {
			log.Printf("hub: node %q unreachable: %v", id, err)
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			_ = resp.Body.Close()
			log.Printf("hub: node %q is rate limited", id)
			continue
		}
		log.Printf("hub: relayed to %q -> %d", id, resp.StatusCode)
		writeResponse(w, resp)
		return
	}

	http.Error(w, "every node is out of headroom", http.StatusTooManyRequests)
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
