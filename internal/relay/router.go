package relay

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

// HubLink is one configured hub this node may spill to. It is the unit the
// router chooses an owner from and forwards through.
type HubLink struct {
	ID          string
	Addr        string
	Token       string
	Fingerprint string
	ClientCert  string
	ClientKey   string

	Session   *tunnel.Session
	Transport http.RoundTripper
	Healthy   bool
	Draining  bool
	LastOK    time.Time
}

// sessionRecord is a node's authoritative owner record for one affinity id.
type sessionRecord struct {
	OwnerHub    string            // current owner hub id; "" means local
	ServingKey  string            // node/hub id from the last response's Served-By
	Served      map[string]string // conversation -> account that last served it
	ServedOrder []string          // conversations in the order they were first served
	Moved       bool              // this session changed accounts and stays summarized
	HomeHub     string            // owner the session started on, or the previous owner
	Boot        string            // this node process's random boot id
	Epoch       uint64            // owner changes
	LastSeen    time.Time
}

// NodeRouter decides where a session runs.
//
// A new session picks a reachable, non-draining hub uniformly at random; the
// owner hub places it by pace. Later turns stick to the owner until its link is
// down, unhealthy or draining, at which point the session fails over to another
// hub and the epoch advances. The old hub never reclaims an existing session.
type NodeRouter struct {
	Local         string
	TargetPct     float64
	Policy        health.Policy
	Cache         *health.Cache
	LocalStatus   func(ctx context.Context) (health.Status, bool)
	Links         []*HubLink
	SessionHeader string
	// Rnd is uniform in [0,1), injectable for tests.
	Rnd func() float64

	mu         sync.Mutex
	sessions   map[string]*sessionRecord
	sessionOps []string
	lastTokens map[string]int
	lastOrder  []string // conversations in the order lastTokens first saw them
	boot       string
}

// lastTokensCap bounds the per-conversation baseline map. Subagents add one
// conversation each, so it would otherwise grow for the life of the tunnel.
const lastTokensCap = 8192

// servedCap bounds the per-session conversation hint map. A session and all its
// subagents share one affinity, so without a bound a client rotating the
// conversation id would grow one record's map for the life of the process.
const servedCap = 64

func NewNodeRouter(local string, links []*HubLink, target float64, policy health.Policy, localStatus func(context.Context) (health.Status, bool)) *NodeRouter {
	return &NodeRouter{
		Local:       local,
		TargetPct:   target,
		Policy:      policy,
		Cache:       health.NewCache(20 * time.Minute),
		LocalStatus: localStatus,
		Links:       links,
		Rnd:         rand.Float64,
		sessions:    map[string]*sessionRecord{},
		lastTokens:  map[string]int{},
		boot:        newBoot(),
	}
}

func newBoot() string {
	var b [4]byte
	if _, err := cryptorand.Read(b[:]); err != nil {
		return fmt.Sprintf("%08x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// link returns one configured hub link by id. The caller must hold r.mu.
func (r *NodeRouter) link(id string) *HubLink {
	for _, l := range r.Links {
		if l.ID == id {
			return l
		}
	}
	return nil
}

// RenameLink makes the id a hub answered with authoritative. The configured
// id is only a provisional label until /hello tells us what the hub calls
// itself.
func (r *NodeRouter) RenameLink(l *HubLink, id string) {
	if l == nil || id == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if l.ID != id {
		l.ID = id
	}
}

// SetLink records a freshly dialed session for a hub.
func (r *NodeRouter) SetLink(id string, sess *tunnel.Session, healthy bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.link(id)
	if l == nil {
		return
	}
	l.Session = sess
	if sess != nil {
		l.Transport = sess.Transport()
	} else {
		l.Transport = nil
	}
	l.Healthy = healthy
	if healthy {
		l.LastOK = time.Now()
	}
}

// SetLinkHealthy marks a link up or down.
func (r *NodeRouter) SetLinkHealthy(id string, healthy bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if l := r.link(id); l != nil {
		l.Healthy = healthy
		if healthy {
			l.LastOK = time.Now()
		}
	}
}

// SetDraining marks a hub as draining so new sessions skip it.
func (r *NodeRouter) SetDraining(id string, draining bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if l := r.link(id); l != nil {
		l.Draining = draining
	}
}

// linkHealthy reports whether a hub link is up. Drain only steers new owner
// choices: an existing session keeps being served while its hub drains.
func (r *NodeRouter) linkHealthy(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.link(id)
	return l != nil && l.Healthy
}

// transportOf returns a link's transport under the router lock.
func (r *NodeRouter) transportOf(id string) http.RoundTripper {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.link(id)
	if l == nil {
		return nil
	}
	return l.Transport
}

// ProbeDraining reads a hub's drain flag over its link. It lets a node exclude
// a hub from new owner choices before the first 503.
func (r *NodeRouter) ProbeDraining(ctx context.Context, id string) (bool, bool) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return r.probeDraining(ctx, id)
}

func (r *NodeRouter) probeDraining(ctx context.Context, id string) (bool, bool) {
	tr := r.transportOf(id)
	if tr == nil {
		return false, false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+id+"/status", nil)
	if err != nil {
		return false, false
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		return false, false
	}
	defer resp.Body.Close()
	var v struct {
		OK       bool `json:"ok"`
		Draining bool `json:"draining"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil || !v.OK {
		return false, false
	}
	return v.Draining, true
}

// PollLink keeps one hub's drain flag and health current. A probe is bounded
// by timeout, so a hung hub cannot keep a dead link looking healthy; two
// consecutive failures mark it down, and one success plus recoverAfter marks it
// healthy again.
func (r *NodeRouter) PollLink(ctx context.Context, id string, interval, timeout, recoverAfter time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	failures := 0
	down := false
	var recovering time.Time
	for {
		probeCtx, cancel := context.WithTimeout(ctx, timeout)
		draining, ok := r.probeDraining(probeCtx, id)
		cancel()
		if ok {
			r.SetDraining(id, draining)
			if down {
				if recovering.IsZero() {
					recovering = time.Now()
				} else if time.Since(recovering) >= recoverAfter {
					r.SetLinkHealthy(id, true)
					down, failures, recovering = false, 0, time.Time{}
				}
			} else {
				r.SetLinkHealthy(id, true)
				failures, recovering = 0, time.Time{}
			}
		} else {
			failures++
			recovering = time.Time{}
			if failures >= 2 && !down {
				r.SetLinkHealthy(id, false)
				down = true
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// availableIDs returns the ids of hubs a new session may pick, with the link
// id copied under the lock so a concurrent RenameLink cannot race the caller.
func (r *NodeRouter) availableIDs(except string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, l := range r.Links {
		if l.ID == except {
			continue
		}
		if l.Healthy && !l.Draining && l.Transport != nil {
			out = append(out, l.ID)
		}
	}
	return out
}

// pickOwner chooses a reachable, non-draining hub uniformly.
func (r *NodeRouter) pickOwner(except string) (string, bool) {
	ids := r.availableIDs(except)
	if len(ids) == 0 {
		return "", false
	}
	return ids[r.pick(len(ids))], true
}

func (r *NodeRouter) pick(n int) int {
	if n <= 1 {
		return 0
	}
	v := r.Rnd()
	if v <= 0 {
		return 0
	}
	if v >= 1 {
		return n - 1
	}
	i := int(v * float64(n))
	if i >= n {
		i = n - 1
	}
	return i
}

// sessionKey names the affinity record from the edge's values.
func (r *NodeRouter) sessionKey(affinity, conversation string) string {
	if affinity != "" {
		return affinity
	}
	return conversation
}

// requestKey names the affinity record from an HTTP request.
func (r *NodeRouter) requestKey(req *http.Request) string {
	return r.sessionKey(req.Header.Get(r.SessionHeader), edge.Conversation(req.Header, r.SessionHeader))
}

// store creates or updates a record and keeps the table bounded.
func (r *NodeRouter) store(key string, rec *sessionRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.sessions[key]; !ok {
		r.sessionOps = append(r.sessionOps, key)
		if len(r.sessionOps) > affinityCap {
			oldest := r.sessionOps[0]
			r.sessionOps = r.sessionOps[1:]
			delete(r.sessions, oldest)
		}
	}
	r.sessions[key] = rec
}

func (r *NodeRouter) record(key string) *sessionRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessions[key]
}

// snapshot returns a copy of a session record under the router lock. Callers
// must not keep a *sessionRecord across a lock release: another request for the
// same session updates it, and reads outside the lock race those writes.
func (r *NodeRouter) snapshot(key string) (sessionRecord, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.sessions[key]
	if !ok {
		return sessionRecord{}, false
	}
	copy := *rec
	if rec.Served != nil {
		copy.Served = make(map[string]string, len(rec.Served))
		for k, v := range rec.Served {
			copy.Served[k] = v
		}
	}
	if rec.ServedOrder != nil {
		copy.ServedOrder = append([]string(nil), rec.ServedOrder...)
	}
	return copy, true
}

// update applies fn to a record under the router lock.
func (r *NodeRouter) update(key string, fn func(*sessionRecord)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec := r.sessions[key]; rec != nil {
		fn(rec)
	}
}

// statusOf reads this node's own allowance or a hub's over its link.
func (r *NodeRouter) statusOf(ctx context.Context, id string) (health.Status, bool) {
	now := time.Now()
	if s, ok := r.Cache.Get(id, now); ok {
		return s, true
	}
	if id == r.Local {
		s, ok := r.LocalStatus(ctx)
		if !ok {
			return health.Status{}, false
		}
		s.At = now
		r.Cache.Put(id, s)
		return s, true
	}
	tr := r.transportOf(id)
	if tr == nil {
		return health.Status{}, false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+id+"/status", nil)
	if err != nil {
		return health.Status{}, false
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		log.Printf("router: status %s: %v", id, err)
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
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil || !v.OK {
		return health.Status{}, false
	}
	s := health.Status{
		MonthlyPct: float64(v.Windows.Monthly.Percent) / 100,
		ResetAt:    v.Windows.Monthly.ResetsAt,
		Headroom:   v.Headroom,
		At:         now,
	}
	r.Cache.Put(id, s)
	return s, true
}

// maybeMoveLocal moves an existing local session to a hub when the hub's key
// has enough more deadline pressure, the same cold-point rule as before.
func (r *NodeRouter) maybeMoveLocal(ctx context.Context, rec *sessionRecord, key string) (string, bool) {
	ls, ok := r.statusOf(ctx, r.Local)
	if !ok || !health.Usable(ls, 0.02) {
		// Unusable local key: any hub will do.
		if l := r.pickOther(""); l != "" {
			r.update(key, func(rec *sessionRecord) {
				rec.HomeHub = rec.OwnerHub
				rec.OwnerHub = l
				rec.Moved = true
				rec.Epoch++
				rec.LastSeen = time.Now()
			})
			return l, true
		}
		return "", false
	}
	var bestID string
	bestPace := -1.0
	now := time.Now()
	for _, id := range r.availableIDs("") {
		s, ok := r.statusOf(ctx, id)
		if !ok || !health.Usable(s, 0.02) {
			continue
		}
		p := health.Pace(s, r.TargetPct, now)
		if p > bestPace {
			bestID, bestPace = id, p
		}
	}
	if bestID == "" {
		return "", false
	}
	lp := health.Pace(ls, r.TargetPct, now)
	if !health.ShouldMove(lp, bestPace, false, true, r.Policy, r.Rnd()) {
		return "", false
	}
	r.update(key, func(rec *sessionRecord) {
		rec.HomeHub = rec.OwnerHub
		rec.OwnerHub = bestID
		rec.Moved = true
		rec.Epoch++
		rec.LastSeen = time.Now()
	})
	return bestID, true
}

// pickOther picks a reachable, non-draining hub other than except.
func (r *NodeRouter) pickOther(except string) string {
	ids := r.availableIDs(except)
	if len(ids) == 0 {
		return ""
	}
	return ids[r.pick(len(ids))]
}

// Target is where a session should go now; "" means this node. affinity is the
// account key that a session and its subagents share; conversation is the one
// conversation whose context growth is tracked. moved is true when an existing
// session is being moved off the account that served it, the case where the
// prompt must be summarized first.
func (r *NodeRouter) Target(affinity, conversation string, tokens int) (peer string, moved bool, blocked bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	key := r.sessionKey(affinity, conversation)
	rec, exists := r.snapshot(key)
	serving := ""
	if exists {
		serving = rec.ServingKey
		if v, ok := rec.Served[conversation]; ok && v != "" {
			serving = v
		}
	}

	r.mu.Lock()
	last := r.lastTokens[conversation]
	r.mu.Unlock()

	if !exists {
		owner, ok := r.pickOwner("")
		if !ok {
			// No hub is reachable: this node keeps serving with its own key.
			r.store(key, &sessionRecord{
				OwnerHub:    "",
				ServingKey:  r.Local,
				Served:      map[string]string{conversation: r.Local},
				ServedOrder: []string{conversation},
				Boot:        r.boot,
				Epoch:       1,
				LastSeen:    time.Now(),
			})
			r.mu.Lock()
			r.noteTokensLocked(conversation, tokens)
			r.mu.Unlock()
			log.Printf("router: session %s starts locally (no hub reachable)", short(key))
			return "", false, false
		}
		r.store(key, &sessionRecord{
			OwnerHub: owner,
			HomeHub:  owner,
			Boot:     r.boot,
			Epoch:    1,
			LastSeen: time.Now(),
		})
		r.mu.Lock()
		r.noteTokensLocked(conversation, tokens)
		r.mu.Unlock()
		log.Printf("router: session %s starts on owner hub %q", short(key), owner)
		return owner, false, false
	}

	// A collapse in the context is a compaction: the cache is being rebuilt
	// anyway, so this is the cheapest moment to move. The comparison is per
	// conversation: a subagent's short prompt is not a collapse of its parent.
	if last > 0 && tokens*2 < last && (rec.OwnerHub == "" || rec.OwnerHub == r.Local) {
		if owner, moved := r.maybeMoveLocal(ctx, &rec, key); moved {
			r.mu.Lock()
			r.noteTokensLocked(conversation, tokens)
			r.mu.Unlock()
			log.Printf("router: session %s compacted, moves to hub %q", short(key), owner)
			return owner, true, false
		}
	}

	// A local session whose last serving account is this node continues here
	// with the same key, without compaction.
	if rec.OwnerHub == "" || rec.OwnerHub == r.Local {
		if serving == "" || serving == r.Local {
			r.mu.Lock()
			r.noteTokensLocked(conversation, tokens)
			r.mu.Unlock()
			r.update(key, func(rec *sessionRecord) { rec.LastSeen = time.Now() })
			return "", false, false
		}
	}

	// Stick to the owner while its link is up. Draining does not evict an
	// existing session; it only keeps new sessions away.
	if r.linkHealthy(rec.OwnerHub) {
		r.mu.Lock()
		r.noteTokensLocked(conversation, tokens)
		r.mu.Unlock()
		return rec.OwnerHub, false, false
	}

	// The owner is gone: fail over to another reachable hub, keeping the
	// serving-key hint so the new owner can avoid a needless compaction.
	old := rec.OwnerHub
	next := r.pickOther(old)
	if next == "" {
		// The last account was remote, and this node cannot reach any hub to
		// continue on it. Serving the raw prefix here would give a second
		// account the conversation, so refuse instead.
		if serving != "" && serving != r.Local {
			r.update(key, func(rec *sessionRecord) {
				rec.OwnerHub = ""
				rec.HomeHub = old
				rec.Epoch++
				rec.LastSeen = time.Now()
			})
			r.mu.Lock()
			r.noteTokensLocked(conversation, tokens)
			r.mu.Unlock()
			log.Printf("router: session %s blocked; serving account %q is unreachable and no hub remains", short(key), serving)
			return "", false, true
		}
		r.update(key, func(rec *sessionRecord) {
			rec.OwnerHub = ""
			rec.HomeHub = old
			rec.Epoch++
			rec.LastSeen = time.Now()
		})
		r.mu.Lock()
		r.noteTokensLocked(conversation, tokens)
		r.mu.Unlock()
		log.Printf("router: session %s fell back local; owner %q unreachable", short(key), old)
		return "", false, false
	}
	var epoch uint64
	movedToNewHub := serving == "" && old != "" && old != r.Local
	r.update(key, func(rec *sessionRecord) {
		// An existing record whose owner was a hub may already have sent the
		// previous request even when no serving key came back. That is a move,
		// not a first placement. Only a session that never had a hub owner is a
		// first placement here.
		if movedToNewHub {
			rec.HomeHub = old
			rec.Moved = true
		} else if serving == "" {
			rec.HomeHub = next
		} else {
			rec.HomeHub = old
		}
		rec.OwnerHub = next
		rec.Epoch++
		epoch = rec.Epoch
		rec.LastSeen = time.Now()
	})
	r.mu.Lock()
	r.noteTokensLocked(conversation, tokens)
	r.mu.Unlock()
	log.Printf("router: session %s failed over %q -> %q (epoch %d)", short(key), old, next, epoch)
	return next, movedToNewHub, false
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
	key := session
	if key == "" {
		return ""
	}
	rec, exists := r.snapshot(key)
	if !exists {
		return ""
	}
	// A session already owned by a hub is the hub's to place.
	if rec.OwnerHub != "" && rec.OwnerHub != r.Local {
		return ""
	}
	next := r.pickOther(rec.OwnerHub)
	if next == "" {
		return ""
	}
	r.update(key, func(rec *sessionRecord) {
		rec.HomeHub = rec.OwnerHub
		rec.OwnerHub = next
		rec.Moved = true
		rec.Epoch++
		rec.LastSeen = time.Now()
	})
	log.Printf("router: session %s failed over to hub %q", short(key), next)
	return next
}

// legacyRelay asks an old hub to route this request. A new hub routes every
// non-control tunnel request anyway, so remove this once every hub is upgraded.
const legacyRelay = "X-Trinity-Relay"

// Forward sends the request to the owner hub, which decides which account
// serves it. The response says which node or hub really served it, so this log
// never names the gateway as the account that spent the allowance.
func (r *NodeRouter) Forward(w http.ResponseWriter, req *http.Request, body []byte, peer string) bool {
	key := r.requestKey(req)
	conversation := edge.Conversation(req.Header, r.SessionHeader)

	for attempt := 0; attempt < 2; attempt++ {
		if peer == "" {
			peer = r.currentOwner(key)
		}
		tr := r.transportOf(peer)
		if tr == nil {
			http.Error(w, "hub unavailable", http.StatusBadGateway)
			return true
		}
		out, err := http.NewRequestWithContext(req.Context(), req.Method, "http://"+peer+req.URL.RequestURI(), bytes.NewReader(body))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return true
		}
		copyHeader(out.Header, req.Header)
		// Internal markers are owned by this router; a client cannot set them.
		for _, h := range []string{
			edge.HeaderOwner, edge.HeaderEpoch, edge.HeaderHome, edge.HeaderServedBy,
			edge.HeaderHop, edge.HeaderFrom, edge.HeaderWantServedBy,
		} {
			out.Header.Del(h)
		}
		rec, hasRec := r.snapshot(key)
		if hasRec {
			out.Header.Set(edge.HeaderOwner, rec.OwnerHub)
			out.Header.Set(edge.HeaderEpoch, fmt.Sprintf("%s-%d", rec.Boot, rec.Epoch))
			if rec.HomeHub != "" {
				out.Header.Set(edge.HeaderHome, rec.HomeHub)
			}
			hint := rec.ServingKey
			if v, ok := rec.Served[conversation]; ok && v != "" {
				hint = v
			}
			if hint != "" {
				out.Header.Set(edge.HeaderServedBy, hint)
			}
			if rec.Moved {
				edge.SetMoved(out.Header)
			}
		}
		out.Header.Set(edge.HeaderWantServedBy, "1")
		out.Header.Set(legacyRelay, "1")
		out.Header.Del(edge.LegacyHeaderForwarded)
		out.Header.Del("Authorization")
		edge.StripHopByHop(out.Header)

		resp, err := tr.RoundTrip(out)
		if err != nil {
			log.Printf("router: hub %q unreachable: %v", peer, err)
			r.SetLinkHealthy(peer, false)
			// The request may have reached the hub before the response was
			// lost; retry as a move so a second hub summarizes rather than
			// sending the raw prefix. A dial failure also over-summarizes,
			// which is the accepted privacy trade-off.
			next := r.failoverToMoved(key, peer)
			if next == "" {
				http.Error(w, "hub unreachable", http.StatusBadGateway)
				return true
			}
			peer = next
			continue
		}

		servedBy := resp.Header.Get(edge.HeaderServedBy)
		resp.Header.Del(edge.HeaderServedBy)
		if servedBy != "" {
			r.update(key, func(rec *sessionRecord) {
				rec.ServingKey = servedBy
				if rec.Served == nil {
					rec.Served = map[string]string{}
				}
				if _, ok := rec.Served[conversation]; !ok {
					rec.ServedOrder = append(rec.ServedOrder, conversation)
					if len(rec.ServedOrder) > servedCap {
						oldest := rec.ServedOrder[0]
						rec.ServedOrder = rec.ServedOrder[1:]
						delete(rec.Served, oldest)
					}
				}
				rec.Served[conversation] = servedBy
				rec.LastSeen = time.Now()
			})
		}
		if servedBy != "" && servedBy != peer {
			log.Printf("router: %s -> %s -> %s answered %d", r.Local, peer, servedBy, resp.StatusCode)
		} else if servedBy != "" {
			log.Printf("router: %s answered %d", servedBy, resp.StatusCode)
		} else {
			log.Printf("router: %s answered %d", peer, resp.StatusCode)
		}

		// The owner changed or the pool there is full: try the other hub once,
		// never more, so two hubs cannot ping-pong a request.
		if (resp.StatusCode == http.StatusConflict ||
			resp.StatusCode == http.StatusTooManyRequests ||
			resp.StatusCode == http.StatusServiceUnavailable) && attempt == 0 {
			// A provider burst limiter is not a spent account. Pass the 429
			// back so the client backs off instead of duplicating the request
			// on the other hub.
			if resp.StatusCode == http.StatusTooManyRequests {
				peek, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
				if edge.ShortTermLimit(peek) {
					orig := resp.Body
					resp.Body = multiReadCloser{Reader: io.MultiReader(bytes.NewReader(peek), orig), closer: orig}
					writeResponse(w, resp)
					return true
				}
			}
			_ = resp.Body.Close()
			// Only a wrong-owner 409 and a draining 503 (Retry-After) prove
			// that no account saw this body. A non-burst 429 and a compaction
			// 503 mean an account may have seen it, so their retry is a move.
			first := resp.StatusCode == http.StatusConflict ||
				(resp.StatusCode == http.StatusServiceUnavailable && resp.Header.Get("Retry-After") != "")
			var next string
			if first {
				next = r.failoverTo(key, peer)
			} else {
				next = r.failoverToMoved(key, peer)
			}
			if next != "" {
				peer = next
				continue
			}
		}
		writeResponse(w, resp)
		return true
	}
	http.Error(w, "hub unavailable", http.StatusBadGateway)
	return true
}

// currentOwner reads the current owner for a record.
func (r *NodeRouter) currentOwner(key string) string {
	rec, ok := r.snapshot(key)
	if !ok {
		return ""
	}
	return rec.OwnerHub
}

// failoverTo moves a record to a reachable hub other than from and returns it.
func (r *NodeRouter) failoverTo(key, from string) string {
	next := r.pickOther(from)
	if next == "" {
		return ""
	}
	r.update(key, func(rec *sessionRecord) {
		if rec.ServingKey == "" {
			rec.HomeHub = next
		} else {
			rec.HomeHub = rec.OwnerHub
			rec.Moved = true
		}
		rec.OwnerHub = next
		rec.Epoch++
		rec.LastSeen = time.Now()
	})
	log.Printf("router: session %s owner %q -> %q", short(key), from, next)
	return next
}

// failoverToMoved moves a record to another hub as a move: Home names the old
// owner, so the next hub summarizes before another account sees the prefix.
// It is for a hub that refused to serve the session, not one whose pool was
// merely full.
func (r *NodeRouter) failoverToMoved(key, from string) string {
	next := r.pickOther(from)
	if next == "" {
		return ""
	}
	r.update(key, func(rec *sessionRecord) {
		rec.HomeHub = from
		rec.OwnerHub = next
		rec.Moved = true
		rec.Epoch++
		rec.LastSeen = time.Now()
	})
	log.Printf("router: session %s moves %q -> %q", short(key), from, next)
	return next
}

// multiReadCloser reads from Reader and closes closer when the response body is
// closed. It keeps a passed-through body's underlying stream from leaking.
type multiReadCloser struct {
	io.Reader
	closer io.Closer
}

func (m multiReadCloser) Close() error { return m.closer.Close() }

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
