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
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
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

// sessionRecord is a node's authoritative owner record for the main
// conversation of one affinity id, or for one subagent conversation. A
// subagent is keyed separately so a parent move cannot drag it to another
// account.
type sessionRecord struct {
	OwnerHub    string            // current owner hub id; "" means local
	ServingKey  string            // node/hub id from the last response's Served-By
	Served      map[string]string // conversation -> account that last served it
	ServedOrder []string          // conversations in the order they were first served
	Moved       map[string]bool   // conversation -> changed accounts
	MovedOrder  []string          // conversations in the order they were marked moved
	MovedAll    bool              // set when no conversation id exists (legacy)
	Direct      map[string]bool   // conversation -> a rate-limit switch left its account
	DirectOrder []string          // conversations in the order they were marked direct
	DirectAll   bool              // set when no conversation id exists (legacy)
	Sent        map[string]bool   // conversation -> a request was written to a hub
	SentOrder   []string          // conversations in the order they were first sent
	HomeHub     string            // owner the session started on, or the previous owner
	Boot        string            // this node process's random boot id
	Epoch       uint64            // owner changes
	LastSeen    time.Time
	// MoveReason is why the pending placement moves; it is printed once on the
	// placement line and then cleared.
	MoveReason string
	// LastPlacement is the fingerprint of the last placement line printed for
	// this session. Identical concurrent placements are logged once.
	LastPlacement string
	// LastPlacementOld is the old side used by the last logged placement. A
	// repeated raw summary is suppressed even when the entry's serving record
	// changed, but a new pending move with a different old side still logs.
	LastPlacementOld string
	// SeenOnly marks a record rebuilt from the persisted seen-affinity set: the
	// affinity was placed by an earlier process, but the per-conversation
	// Served/Sent hints are gone. A conversation with no hint is moved, never
	// new.
	SeenOnly bool
}

// markConversation records conv in a bounded per-session set.
func markConversation(set map[string]bool, order []string, conv string, cap int) (map[string]bool, []string) {
	if set == nil {
		set = map[string]bool{}
	}
	if set[conv] {
		return set, order
	}
	set[conv] = true
	order = append(order, conv)
	if len(order) > cap {
		oldest := order[0]
		order = order[1:]
		delete(set, oldest)
	}
	return set, order
}

// markMoved records that this conversation changed accounts.
func (rec *sessionRecord) markMoved(conversation string) {
	if conversation == "" {
		rec.MovedAll = true
		return
	}
	rec.Moved, rec.MovedOrder = markConversation(rec.Moved, rec.MovedOrder, conversation, stateCap)
}

// markSent records that this conversation was written to a hub.
func (rec *sessionRecord) markSent(conversation string) {
	rec.Sent, rec.SentOrder = markConversation(rec.Sent, rec.SentOrder, conversation, stateCap)
}

// markDirect records that this conversation is switching accounts because of a
// rate or allowance limit, so the next turn is forwarded as it stands.
func (rec *sessionRecord) markDirect(conversation string) {
	if conversation == "" {
		rec.DirectAll = true
		return
	}
	rec.Direct, rec.DirectOrder = markConversation(rec.Direct, rec.DirectOrder, conversation, stateCap)
}

// direct reports whether this conversation still has a pending rate-limit switch.
func (rec *sessionRecord) direct(conversation string) bool {
	return rec.DirectAll || rec.Direct[conversation]
}

// clearDirect drops the pending switch once the new account has served the
// conversation; later turns on it then stay raw while it is usable.
func (rec *sessionRecord) clearDirect(conversation string) {
	if conversation == "" {
		rec.DirectAll = false
		return
	}
	if _, ok := rec.Direct[conversation]; !ok {
		return
	}
	delete(rec.Direct, conversation)
	for i, id := range rec.DirectOrder {
		if id == conversation {
			rec.DirectOrder = append(rec.DirectOrder[:i], rec.DirectOrder[i+1:]...)
			break
		}
	}
}

// moved reports whether this conversation must be summarized on later turns.
func (rec *sessionRecord) moved(conversation string) bool {
	return rec.MovedAll || rec.Moved[conversation]
}

// restoredUnknown reports whether a restored record has no per-conversation
// hint and the conversation may have been served before the record was lost.
// The persisted conversation set answers it: one it recorded was placed under
// the affinity before (a move), one it never recorded was created after the
// restart (a first placement). Without a conversation id nothing can be
// checked, so the move stands.
func (r *NodeRouter) restoredUnknown(key string, rec sessionRecord, conversation string) bool {
	if !rec.SeenOnly || rec.Served[conversation] != "" || rec.Sent[conversation] {
		return false
	}
	if conversation == "" {
		return true
	}
	return !r.conversationNew(key, conversation)
}

// markAccountChange marks only conversations whose last serving account was
// the failed owner (or that were sent with no serving account). A conversation
// served by a different live account keeps its per-conversation hint and is not
// marked moved.
func (rec *sessionRecord) markAccountChange(conversation, oldOwner string) {
	if conversation == "" {
		rec.MovedAll = true
	}
	// Mark Sent first, then Served conversations: the Served marks are the
	// authoritative ones and must survive the cap when a session has hundreds
	// of subagents.
	for conv := range rec.Sent {
		if rec.Served[conv] == "" {
			rec.markMoved(conv)
		}
	}
	for conv, served := range rec.Served {
		if served == oldOwner {
			rec.markMoved(conv)
		}
	}
	if conversation != "" && rec.Served[conversation] == "" && rec.Sent[conversation] {
		rec.markMoved(conversation)
	}
}

// NodeRouter decides where a session runs.
//
// A new session draws a reachable, non-draining hub as its owner, weighted by
// pace; the owner hub draws the serving account from its pool. Later turns
// stick to the owner until its link is down, unhealthy or draining, at which
// point the session fails over to another hub and the epoch advances. The old
// hub never reclaims an existing session.
type NodeRouter struct {
	Local         string
	TargetPct     float64
	Cache         *health.Cache
	LocalStatus   func(ctx context.Context) (health.Status, bool)
	Links         []*HubLink
	SessionHeader string
	// Rnd is uniform in [0,1), injectable for tests.
	Rnd func() float64
	// probeTimeout bounds one hub's status probe while a new session's owner
	// is drawn. Zero means statusProbeTimeout; tests lower it to keep a
	// deliberately blocked probe short.
	probeTimeout time.Duration
	// Seen is the persisted affinity set. Nil disables the feature, so tests
	// and routers built without it keep the in-memory behaviour.
	Seen *SeenAffinity

	mu           sync.Mutex
	sessions     map[string]*sessionRecord
	sessionOps   []string
	localBlocked map[string]bool
	boot         string
}

// statusProbeTimeout is how long one hub's status probe may take during a new
// session's owner draw. Probes run concurrently, so a slow hub cannot starve
// the others and the whole draw waits at most this long.
const statusProbeTimeout = 3 * time.Second

// servedCap bounds the per-session conversation hint map. A session and all its
// subagents share one affinity, so without a bound a client rotating the
// conversation id would grow one record's map for the life of the process.
const servedCap = 64

// stateCap bounds the per-conversation moved/sent bookkeeping. It is larger
// than servedCap because a session with many subagents can legitimately touch
// more conversations than the hint map keeps.
const stateCap = 256

// NewNodeRouter builds a router. The policy argument is kept for callers that
// still pass the legacy move knobs; weighted placement no longer reads it.
func NewNodeRouter(local string, links []*HubLink, target float64, _ health.Policy, localStatus func(context.Context) (health.Status, bool)) *NodeRouter {
	return &NodeRouter{
		Local:       local,
		TargetPct:   target,
		Cache:       health.NewCache(20 * time.Minute),
		LocalStatus: localStatus,
		Links:       links,
		Rnd:         rand.Float64,
		sessions:    map[string]*sessionRecord{},
		boot:        newBoot(),
	}
}

// SetStatusMaxAge bounds the hub status cache by the freshness limit. A
// configured limit shorter than the default keeps a peer's health re-read
// within minutes instead of the old fixed twenty.
func (r *NodeRouter) SetStatusMaxAge(d time.Duration) {
	ttl := 20 * time.Minute
	if d > 0 && d < ttl {
		ttl = d
	}
	r.mu.Lock()
	r.Cache = health.NewCache(ttl)
	r.mu.Unlock()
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

// pickOwner picks the hub that owns a new session: a weighted draw over the
// reachable hubs by deadline pressure. The local account is not in this draw;
// it participates in the owner hub's pool and serves locally when that draw
// picks it.
func (r *NodeRouter) pickOwner(ctx context.Context) (string, bool) {
	ids := r.availableIDs("")
	if len(ids) == 0 {
		return "", false
	}
	now := time.Now()
	// Probe each hub with its own bound and all at once: a status endpoint
	// that hangs cannot spend the budget of the hubs after it, and the whole
	// draw waits for at most one probe timeout.
	limit := r.probeTimeout
	if limit <= 0 {
		limit = statusProbeTimeout
	}
	cands := make([]placementCandidate, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			probeCtx, cancel := context.WithTimeout(ctx, limit)
			defer cancel()
			s, ok := r.statusOf(probeCtx, id)
			cands[i] = placementCandidate{ID: id, Status: s, Known: ok}
		}(i, id)
	}
	wg.Wait()
	cands = freshCandidates(cands)
	if len(cands) == 0 {
		// Every hub reported a stale snapshot. The local fallback in Target
		// applies instead of drawing an owner whose quota data is not usable.
		return "", false
	}
	assignPlacementWeights(cands, r.TargetPct, now)
	return cands[pickPlacement(cands, r.rnd())].ID, true
}

// freshCandidates drops candidates that explicitly reported a stale snapshot.
// An unknown status (a probe failure) stays in the draw with its floor weight,
// so a transient probe error keeps today's behaviour.
func freshCandidates(cands []placementCandidate) []placementCandidate {
	out := cands[:0]
	for _, c := range cands {
		if c.Known && c.Status.Stale {
			continue
		}
		out = append(out, c)
	}
	return out
}

// rnd is the draw source. A router built without NewNodeRouter (tests) is
// deterministic and picks the heaviest candidate.
func (r *NodeRouter) rnd() float64 {
	if r.Rnd != nil {
		return r.Rnd()
	}
	return 0
}

// isLocalAccount reports whether account is served by this node, including
// one of this node's own provider accounts ("laptop/opencode-go").
func (r *NodeRouter) isLocalAccount(account string) bool {
	if account == r.Local {
		return true
	}
	return r.Local != "" && strings.HasPrefix(account, r.Local+"/")
}

// setLocalAccountBlocked records that a local provider account cannot serve
// until a hub grants it again. The target turn then goes through hub placement
// so a blocked account is not kept and its conversation moves with a summary.
func (r *NodeRouter) setLocalAccountBlocked(account string, blocked bool) {
	if r == nil || account == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if blocked {
		if r.localBlocked == nil {
			r.localBlocked = map[string]bool{}
		}
		r.localBlocked[account] = true
		return
	}
	delete(r.localBlocked, account)
}

func (r *NodeRouter) localAccountBlocked(account string) bool {
	if r == nil || account == "" {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.localBlocked[account]
}

// ClearLocalProviderBlock clears the local block for a provider account once
// this node has actually served a request on it, instead of when a hub grants a
// serve-local placement from possibly stale cached state.
func (r *NodeRouter) ClearLocalProviderBlock(provider string) {
	if r == nil || r.Local == "" || provider == "" {
		return
	}
	r.setLocalAccountBlocked(r.Local+"/"+provider, false)
}

// LocalProviderHint returns the provider name of the local provider account
// that last served this conversation, so the edge reapplies the hub-selected
// provider hint on later locally served turns instead of running the local
// priority chain.
func (r *NodeRouter) LocalProviderHint(affinity, conversation string, subagent bool) string {
	key := r.sessionKey(affinity, conversation, subagent)
	rec, ok := r.snapshot(key)
	if !ok || r.Local == "" {
		return ""
	}
	serving := rec.Served[conversation]
	if serving == "" {
		// A new conversation under an already placed affinity has no per-
		// conversation entry yet; keep the account that last served the
		// affinity instead of falling back to the local priority chain.
		serving = rec.ServingKey
	}
	prefix := r.Local + "/"
	if !strings.HasPrefix(serving, prefix) {
		return ""
	}
	return strings.TrimPrefix(serving, prefix)
}

// RecordLocalProvider records which provider actually served a locally handled
// provider-account conversation, so later local turns keep its hint and a
// local block on that account matches the session record.
func (r *NodeRouter) RecordLocalProvider(affinity, conversation string, subagent bool, provider string) {
	if r == nil || r.Local == "" || provider == "" {
		return
	}
	account := r.Local + "/" + provider
	key := r.sessionKey(affinity, conversation, subagent)
	r.update(key, func(rec *sessionRecord) {
		if rec.OwnerHub != "" && rec.OwnerHub != r.Local {
			return
		}
		rec.ServingKey = account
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
		rec.Served[conversation] = account
		rec.clearDirect(conversation)
		rec.LastSeen = time.Now()
	})
}

// sessionKey names the placement record from the edge's values. The main
// conversation of a session shares its affinity record; a subagent has its own
// true session id and gets its own record, so the parent's moves and quota
// failover do not move it.
func (r *NodeRouter) sessionKey(affinity, conversation string, subagent bool) string {
	if affinity == "" {
		return conversation
	}
	if subagent && conversation != "" {
		return affinity + "\x00" + conversation
	}
	return affinity
}

// requestKey names the affinity record from an HTTP request.
func (r *NodeRouter) requestKey(req *http.Request) string {
	return r.sessionKey(req.Header.Get(r.SessionHeader), edge.Conversation(req.Header, r.SessionHeader), edge.Subagent(req.Header))
}

// seenKey names a persisted affinity: the affinity when the request has one,
// else the conversation, matching the main-conversation session key.
func seenKey(affinity, conversation string) string {
	if affinity != "" {
		return affinity
	}
	return conversation
}

// seenKnown reports whether key is known to the persisted set, or the set is
// degraded and so every affinity not yet placed must be treated as moved.
func (r *NodeRouter) seenKnown(key string) bool {
	if r.Seen == nil || key == "" {
		return false
	}
	return r.Seen.Known(key) || r.Seen.Degraded()
}

// conversationNew reports whether the persisted set proves the conversation was
// never placed under key: the set is healthy, it records conversations, and it
// does not hold this one. Only then may a restored record first-place it. A
// degraded or version-1 set proves nothing, so its conversations stay moves.
func (r *NodeRouter) conversationNew(key, conversation string) bool {
	if r.Seen == nil || key == "" || conversation == "" {
		return false
	}
	if r.Seen.Degraded() || r.Seen.ConversationsUnknown() {
		return false
	}
	return !r.Seen.KnownConversation(key, conversation)
}

// observeConversation records a conversation this node placed, so a later
// process knows a restored conversation under a known affinity is a move.
func (r *NodeRouter) observeConversation(key, conversation string) {
	if r.Seen == nil || key == "" || conversation == "" {
		return
	}
	r.Seen.ObserveConversation(key, conversation)
}

// affinityLive reports whether this process holds a live record for the
// affinity's main conversation, i.e. one it placed rather than rebuilt from the
// persisted set. A brand-new subagent under such an affinity is a first
// placement; under an affinity that is only remembered on disk it is moved,
// like any conversation restored after a restart.
func (r *NodeRouter) affinityLive(affinity string) bool {
	if affinity == "" {
		return false
	}
	rec, ok := r.snapshot(affinity)
	return ok && !rec.SeenOnly
}

// observeSeen records an affinity at its first placement in this process. It is
// called outside r.mu, after the record is stored.
func (r *NodeRouter) observeSeen(key string) {
	if r.Seen == nil || key == "" {
		return
	}
	r.Seen.Observe(key)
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
	if rec.Moved != nil {
		copy.Moved = make(map[string]bool, len(rec.Moved))
		for k, v := range rec.Moved {
			copy.Moved[k] = v
		}
	}
	if rec.MovedOrder != nil {
		copy.MovedOrder = append([]string(nil), rec.MovedOrder...)
	}
	if rec.Sent != nil {
		copy.Sent = make(map[string]bool, len(rec.Sent))
		for k, v := range rec.Sent {
			copy.Sent[k] = v
		}
	}
	if rec.SentOrder != nil {
		copy.SentOrder = append([]string(nil), rec.SentOrder...)
	}
	if rec.Direct != nil {
		copy.Direct = make(map[string]bool, len(rec.Direct))
		for k, v := range rec.Direct {
			copy.Direct[k] = v
		}
	}
	if rec.DirectOrder != nil {
		copy.DirectOrder = append([]string(nil), rec.DirectOrder...)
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
		if r.LocalStatus == nil {
			return health.Status{}, false
		}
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
		Fresh    *bool   `json:"fresh"`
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
	// A missing fresh field is an older hub and stays usable. An explicit
	// false marks the status stale: the owner draw drops it below.
	stale := v.Fresh != nil && !*v.Fresh
	s := health.Status{
		MonthlyPct: float64(v.Windows.Monthly.Percent) / 100,
		ResetAt:    v.Windows.Monthly.ResetsAt,
		Headroom:   v.Headroom,
		At:         now,
		Stale:      stale,
	}
	r.Cache.Put(id, s)
	return s, true
}

// cachedPace returns a node's last known pace, or -1 when no status is cached.
// It never fetches status just to log.
func (r *NodeRouter) cachedPace(id string) float64 {
	s, ok := r.Cache.Get(id, time.Now())
	if !ok {
		return -1
	}
	return health.Pace(s, r.TargetPct, time.Now())
}

// claimPlacementLine renders a placement line with the session's pending move
// reason and claims it under the router lock. The fingerprint is the summary as
// it prints, with the entry-side old side blanked, so a repeated raw summary
// dedupes even when the entry's serving record has advanced, and two summaries
// whose only difference is float precision below what the line prints dedupe
// too. A render that returns "" is not a placement line and is not claimed. The
// claim and the check happen under the lock, so identical concurrent placements
// produce one line.
func (r *NodeRouter) claimPlacementLine(key string, render func(moveReason string) (line, fingerprint, old string)) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec := r.sessions[key]
	if rec == nil {
		return "", false
	}
	reason := rec.MoveReason
	line, fingerprint, old := render(reason)
	if line == "" || fingerprint == "" {
		return "", false
	}
	if fingerprint == rec.LastPlacement {
		// The same hub placement repeated. Only a new pending move whose old
		// side is known and differs from the last line's move is a real second
		// move; an absent or unknown old side is not evidence of one.
		if reason == "" || old == "" || old == "unknown" ||
			rec.LastPlacementOld == "" || old == rec.LastPlacementOld {
			return "", false
		}
	}
	rec.LastPlacement = fingerprint
	rec.LastPlacementOld = old
	rec.MoveReason = ""
	return line, true
}

// placementLine resolves the old side of a move and renders the line. A summary
// of kind first is still a move when the entry node itself has a pending move
// reason (an owner failover) and the selected serving node differs from the last
// one the entry saw: the hub had no affinity for the session and reported a
// first placement, but the operator needs the old -> new pair. A pending move
// that selects the same serving node is not a new placement and returns "".
func (r *NodeRouter) placementLine(summary placementSummary, prevServing, moveReason string) (line, fingerprint, old string) {
	// The fingerprint is the summary as the hub sent it, with the entry-derived
	// old side removed. A hub-known old side stays part of it, so a different
	// hub placement is still a different line.
	canonical := summary
	if canonical.Old == "unknown" {
		canonical.Old = ""
	}
	fingerprint = canonical.line()

	if !isMoveKind(summary.Kind) && moveReason != "" {
		newName := summary.New
		if newName == "" {
			newName = summary.Selected.ID
		}
		oldName := prevServing
		if oldName == "" {
			oldName = "unknown"
		}
		if newName == "" || newName == oldName {
			return "", fingerprint, oldName
		}
		summary.Kind = placementKindMove
		summary.Old = oldName
		summary.New = newName
		if summary.NewPace == nil && summary.Selected.Pace != nil {
			p := *summary.Selected.Pace
			summary.NewPace = &p
		}
		if oldName != "unknown" && summary.OldPace == nil {
			if p := r.cachedPace(oldName); p >= 0 {
				summary.OldPace = &p
			}
		}
		summary.MoveReason = moveReason
		return summary.line(), fingerprint, oldName
	}
	if isMoveKind(summary.Kind) {
		if summary.Old == "" || summary.Old == "unknown" {
			if prevServing != "" {
				summary.Old = prevServing
			} else {
				summary.Old = "unknown"
			}
		}
		if summary.Old != "unknown" && summary.OldPace == nil {
			if p := r.cachedPace(summary.Old); p >= 0 {
				summary.OldPace = &p
			}
		}
		if summary.New == "" {
			summary.New = summary.Selected.ID
		}
		if summary.NewPace == nil && summary.Selected.Pace != nil {
			p := *summary.Selected.Pace
			summary.NewPace = &p
		}
		if moveReason != "" && (summary.Kind == placementKindMove || summary.MoveReason == "") {
			// A hub move's selection reason is generic; the entry knows why
			// this session left its account (compaction, failover). A fallback
			// has its own, more specific reason and keeps it.
			summary.MoveReason = moveReason
		}
		return summary.line(), fingerprint, summary.Old
	}
	return summary.line(), fingerprint, ""
}

// rememberPlacementServing records the account a hub's placement summary named
// as served, so a retry on another hub keeps that account. With the hint the
// second hub forwards to it and carries no summary, instead of placing it again
// and reporting a second move for one placement. The emitting hub itself and
// this node are not serving hints.
func (r *NodeRouter) rememberPlacementServing(key, conversation, raw string) {
	s, ok := decodePlacement(raw)
	if !ok || s.Selected.ID == "" || s.Selected.ID == s.Owner || s.Selected.ID == r.Local {
		return
	}
	r.update(key, func(rec *sessionRecord) {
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
		rec.Served[conversation] = s.Selected.ID
		rec.ServingKey = s.Selected.ID
		rec.LastSeen = time.Now()
	})
}

// settlePlacement clears the one-shot placement markers after a response the
// client will see.
func (r *NodeRouter) settlePlacement(key string) {
	r.update(key, func(rec *sessionRecord) {
		rec.MoveReason = ""
	})
}

// logPlacement prints one router: place line from the hub's summary. The old
// side of a move falls back to the entry's last serving key when the hub did
// not know it, and its pace comes from the entry's cache; nothing is fetched.
func (r *NodeRouter) logPlacement(key, session, conversation, raw, prevServing string) bool {
	summary, ok := decodePlacement(raw)
	if !ok {
		return false
	}
	line, claimed := r.claimPlacementLine(key, func(moveReason string) (string, string, string) {
		return r.placementLine(summary, prevServing, moveReason)
	})
	if !claimed {
		return false
	}
	log.Printf("router: place %s %s", sessionFields(session, conversation), line)
	return true
}

// pickHub draws another reachable, non-draining hub with the same pace weights.
// It is used when a hub must be left (failure or a spent plan), so the hub being
// left is not a candidate.
func (r *NodeRouter) pickHub(ctx context.Context, except string) (string, bool) {
	now := time.Now()
	var cands []placementCandidate
	for _, id := range r.availableIDs(except) {
		s, ok := r.statusOf(ctx, id)
		cands = append(cands, placementCandidate{ID: id, Status: s, Known: ok})
	}
	cands = freshCandidates(cands)
	if len(cands) == 0 {
		return "", false
	}
	assignPlacementWeights(cands, r.TargetPct, now)
	return cands[pickPlacement(cands, r.rnd())].ID, true
}

// Target is where a conversation should go now; "" means this node. affinity is
// the account key the main conversation and its subagents share; conversation
// is the true session id. A subagent conversation has its own placement record,
// so it can run on a different node or hub from its parent. moved is true when
// an existing conversation is being moved off the account that served it, the
// case where the prompt must be summarized first.
//
// A session stays on the account serving it while that account is reachable.
// A client-side compaction is not a move: the account keeps the session, the
// same way a model switch does. Only a spent plan (a 429 that is not the burst
// limiter) or a failed/unreachable account moves an existing conversation.
func (r *NodeRouter) Target(affinity, conversation string, _ int, subagent bool) (peer string, moved bool, blocked bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	key := r.sessionKey(affinity, conversation, subagent)
	sk := seenKey(affinity, conversation)
	rec, exists := r.snapshot(key)
	serving := ""
	if exists {
		serving = rec.Served[conversation]
		if conversation == "" {
			serving = rec.ServingKey
		}
	}

	// A record rebuilt from the persisted set has no per-conversation hint, so
	// the conversation may have been served before the state was lost. It is
	// moved, never first-placed: keep a live hub owner, or draw another hub.
	// This runs before the local-serving shortcut, so a restored record that
	// happens to point here cannot fall through to serving raw locally.
	if exists && r.restoredUnknown(key, rec, conversation) {
		if rec.OwnerHub != "" && r.linkHealthy(rec.OwnerHub) {
			r.update(key, func(rec *sessionRecord) {
				rec.MoveReason = "seen-affinity restored"
				rec.LastSeen = time.Now()
			})
			log.Printf("router: %s known affinity without live state; moving on owner hub %q", sessionFields(key, conversation), rec.OwnerHub)
			return rec.OwnerHub, true, false
		}
		old := rec.OwnerHub
		next, ok := r.pickHub(ctx, old)
		if !ok {
			r.update(key, func(rec *sessionRecord) {
				rec.OwnerHub = ""
				rec.HomeHub = old
				rec.Epoch++
				rec.LastSeen = time.Now()
			})
			log.Printf("router: %s blocked; known affinity without live state", sessionFields(key, conversation))
			return "", false, true
		}
		var epoch uint64
		r.update(key, func(rec *sessionRecord) {
			rec.HomeHub = old
			rec.OwnerHub = next
			rec.MoveReason = "seen-affinity restored"
			rec.Epoch++
			epoch = rec.Epoch
			rec.LastSeen = time.Now()
		})
		log.Printf("router: %s restored failover %q -> %q (epoch %d reason=seen-affinity restored)",
			sessionFields(key, conversation), old, next, epoch)
		return next, true, false
	}

	if !exists {
		// The affinity is in the persisted set (or the set is degraded), so it
		// has been placed before even though this process has no record. It is
		// moved on its first placement here; with no hub it is refused rather
		// than served with this node's key. A live main record means the
		// affinity was placed by this process, so a new conversation under it
		// (typically a subagent) is a normal first placement.
		if r.seenKnown(sk) && !r.affinityLive(affinity) && !r.conversationNew(key, conversation) {
			owner, ok := r.pickOwner(ctx)
			if !ok {
				log.Printf("router: %s blocked; known affinity without live state and no hub reachable", sessionFields(key, conversation))
				return "", false, true
			}
			r.store(key, &sessionRecord{
				OwnerHub:   owner,
				Boot:       r.boot,
				Epoch:      1,
				SeenOnly:   true,
				MoveReason: "seen-affinity restored",
				LastSeen:   time.Now(),
			})
			r.observeSeen(sk)
			log.Printf("router: %s known affinity without live state; moving on owner hub %q", sessionFields(key, conversation), owner)
			return owner, true, false
		}
		owner, ok := r.pickOwner(ctx)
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
			r.observeSeen(sk)
			log.Printf("router: %s starts locally (no hub reachable)", sessionFields(key, conversation))
			return "", false, false
		}
		r.store(key, &sessionRecord{
			OwnerHub: owner,
			HomeHub:  owner,
			Boot:     r.boot,
			Epoch:    1,
			LastSeen: time.Now(),
		})
		r.observeSeen(sk)
		log.Printf("router: %s starts on owner hub %q", sessionFields(key, conversation), owner)
		return owner, false, false
	}

	// A local session whose last serving account is this node continues here
	// with the same key, without compaction. A conversation that was written to
	// a hub but never got a serving key back is not local: it may have been
	// seen there.
	if rec.OwnerHub == "" || rec.OwnerHub == r.Local {
		// A new conversation under a placed affinity has no per-conversation
		// entry yet; its placed account is the affinity's serving key (the same
		// fallback LocalProviderHint uses). Check that account too, so a new
		// conversation on a locally blocked provider is handed to a hub instead
		// of forcing the blocked provider hint on the edge.
		placed := serving
		if placed == "" {
			placed = rec.ServingKey
		}
		if r.isLocalAccount(placed) && r.localAccountBlocked(placed) {
			// The serving provider account on this node is unavailable (for
			// example OpenDesign after a 429). Do not continue raw here on
			// another local provider: send the turn to a hub so it treats the
			// account as not kept and applies the direct-switch rule, keeping
			// the old account hint for the move decision. The switch is caused
			// by a rate/allowance limit, so the conversation is forwarded as it
			// stands rather than summarized.
			hub := rec.OwnerHub
			if hub == r.Local {
				hub = ""
			}
			if hub != "" && r.linkHealthy(hub) {
				r.update(key, func(rec *sessionRecord) { rec.LastSeen = time.Now() })
				return hub, false, false
			}
			next, ok := r.pickHub(ctx, "")
			if !ok {
				log.Printf("router: %s blocked; local account %q unavailable and no hub reachable", sessionFields(key, conversation), placed)
				return "", false, true
			}
			var epoch uint64
			r.update(key, func(rec *sessionRecord) {
				rec.HomeHub = rec.OwnerHub
				rec.OwnerHub = next
				rec.markDirect(conversation)
				rec.MoveReason = "local provider account unavailable"
				rec.Epoch++
				epoch = rec.Epoch
				rec.LastSeen = time.Now()
			})
			log.Printf("router: %s handing %q to hub %q (epoch %d reason=local provider account unavailable)",
				sessionFields(key, conversation), placed, next, epoch)
			return next, false, false
		}
		if r.isLocalAccount(serving) || (serving == "" && !rec.Sent[conversation]) {
			r.update(key, func(rec *sessionRecord) { rec.LastSeen = time.Now() })
			r.observeConversation(key, conversation)
			return "", false, false
		}
	}

	// Stick to the owner while its link is up. Draining does not evict an
	// existing session; it only keeps new sessions away.
	if r.linkHealthy(rec.OwnerHub) {
		return rec.OwnerHub, false, false
	}

	// The owner is gone: fail over to another reachable hub, keeping the
	// serving-key hint so the new owner can avoid a needless compaction.
	old := rec.OwnerHub
	next, ok := r.pickHub(ctx, old)
	if !ok {
		// The last account was remote or a request was already written to a
		// hub, and this node cannot reach one to continue on it. Serving the
		// raw prefix here would give a second account the conversation, so
		// refuse instead. A local serving key or a never-sent conversation may
		// still be served locally.
		if (serving != "" && !r.isLocalAccount(serving)) || (serving == "" && rec.Sent[conversation]) {
			r.update(key, func(rec *sessionRecord) {
				rec.OwnerHub = ""
				rec.HomeHub = old
				rec.Epoch++
				rec.LastSeen = time.Now()
			})
			log.Printf("router: %s blocked; previous serving account/sent request cannot be continued locally (serving=%q)", sessionFields(key, conversation), serving)
			return "", false, true
		}
		r.update(key, func(rec *sessionRecord) {
			rec.OwnerHub = ""
			rec.HomeHub = old
			rec.Epoch++
			rec.LastSeen = time.Now()
		})
		log.Printf("router: %s fell back local; owner %q unreachable", sessionFields(key, conversation), old)
		r.observeConversation(key, conversation)
		return "", false, false
	}
	var epoch uint64
	var currentMoved bool
	r.update(key, func(rec *sessionRecord) {
		// The owner changed. Every conversation the old account may have seen
		// is marked moved; a conversation that was never served or sent is
		// still a first placement even under the same affinity.
		rec.markAccountChange(conversation, old)
		currentMoved = rec.moved(conversation)
		if currentMoved {
			rec.HomeHub = old
		} else {
			rec.HomeHub = next
		}
		rec.OwnerHub = next
		rec.MoveReason = "owner hub unreachable"
		rec.Epoch++
		epoch = rec.Epoch
		rec.LastSeen = time.Now()
	})
	log.Printf("router: %s failed over %q -> %q (epoch %d old_pace=%s new_pace=%s reason=owner hub unreachable)",
		sessionFields(key, conversation), old, next, epoch, paceValue(r.cachedPace(old)), paceValue(r.cachedPace(next)))
	return next, currentMoved, false
}

// Failover is called after a 429 that is not the burst limiter: the plan is
// spent, so the conversation may move to another account. The next hub is drawn
// by pace weight and the spent local account is never a candidate.
func (r *NodeRouter) Failover(ctx context.Context, session, conversation string, subagent bool) string {
	key := r.sessionKey(session, conversation, subagent)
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
	next, ok := r.pickHub(ctx, rec.OwnerHub)
	if !ok {
		return ""
	}
	old := rec.OwnerHub
	oldName, oldPace := old, r.cachedPace(old)
	if old == "" {
		// A locally served session has no owner hub; name the local account
		// and show its last known pace rather than an empty old side.
		oldName, oldPace = r.Local, r.cachedPace(r.Local)
	}
	r.update(key, func(rec *sessionRecord) {
		rec.HomeHub = rec.OwnerHub
		rec.OwnerHub = next
		rec.markDirect(conversation)
		rec.MoveReason = "plan spent"
		rec.Epoch++
		rec.LastSeen = time.Now()
	})
	log.Printf("router: %s failed over to hub %q (old=%q old_pace=%s new_pace=%s reason=plan spent)",
		sessionFields(key, conversation), next, oldName, paceValue(oldPace), paceValue(r.cachedPace(next)))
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
	session := req.Header.Get(r.SessionHeader)
	if session == "" {
		session = conversation
	}

	for attempt := 0; attempt < 2; attempt++ {
		// A canceled caller is gone. Retrying on its context cannot succeed,
		// and failing over would move a session whose hub never failed.
		if err := req.Context().Err(); err != nil {
			log.Printf("router: %s caller context done; not attempting hub: %v", sessionFields(key, conversation), err)
			return true
		}
		if peer == "" {
			peer = r.currentOwner(key)
		}
		tr := r.transportOf(peer)
		if tr == nil {
			http.Error(w, "hub unavailable", http.StatusServiceUnavailable)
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
			edge.HeaderHop, edge.HeaderFrom, edge.HeaderWantServedBy, edge.HeaderNewConversation,
			edge.HeaderPlacement, edge.HeaderWantPlacement, edge.HeaderProviderHint,
		} {
			out.Header.Del(h)
		}
		rec, hasRec := r.snapshot(key)
		prevServing := ""
		if hasRec {
			prevServing = rec.Served[conversation]
			if prevServing == "" && conversation == "" {
				prevServing = rec.ServingKey
			}
		}
		if hasRec {
			moved := rec.moved(conversation) || r.restoredUnknown(key, rec, conversation)
			direct := rec.direct(conversation)
			out.Header.Set(edge.HeaderOwner, rec.OwnerHub)
			out.Header.Set(edge.HeaderEpoch, fmt.Sprintf("%s-%d", rec.Boot, rec.Epoch))
			if moved || direct {
				if rec.HomeHub != "" {
					out.Header.Set(edge.HeaderHome, rec.HomeHub)
				}
			}
			hint := rec.Served[conversation]
			if hint == "" && conversation == "" {
				hint = rec.ServingKey
			}
			if hint != "" {
				out.Header.Set(edge.HeaderServedBy, hint)
			}
			if direct {
				// A rate-limit switch keeps its representation: the new account
				// sees the cached summary when one exists, else the raw body.
				edge.SetDirectSwitch(out.Header)
			} else if moved {
				edge.SetMoved(out.Header)
			}
			if !direct && !rec.MovedAll && !rec.moved(conversation) && !r.restoredUnknown(key, rec, conversation) &&
				rec.Served[conversation] == "" && !rec.Sent[conversation] {
				out.Header.Set(edge.HeaderNewConversation, "1")
			}
		} else if r.seenKnown(seenKey(session, conversation)) {
			// Defence in depth: no record at all, but the persisted set knows
			// the affinity (or the set is degraded), so an eviction may have
			// raced Target or a caller skipped it. Never advertise such a
			// request as new.
			edge.SetMoved(out.Header)
		}
		// Always ask: the hub alone knows whether this turn places. A sticky
		// turn can still become a hub move when the serving account is gone or
		// the hub lost its affinity, and the entry must not lose that report.
		out.Header.Set(edge.HeaderWantPlacement, "1")
		out.Header.Set(edge.HeaderWantServedBy, "1")
		out.Header.Set(legacyRelay, "1")
		out.Header.Del(edge.LegacyHeaderForwarded)
		out.Header.Del("Authorization")
		edge.StripHopByHop(out.Header)

		var wrote atomic.Bool
		trace := &httptrace.ClientTrace{
			WroteRequest: func(info httptrace.WroteRequestInfo) {
				if info.Err == nil {
					wrote.Store(true)
				}
			},
		}
		out = out.WithContext(httptrace.WithClientTrace(out.Context(), trace))

		resp, err := tr.RoundTrip(out)
		wroteRequest := wrote.Load()
		notServed := false
		egressFailed := false
		poolFull := false
		compactionUnavailable := false
		placementHdr := ""
		if resp != nil {
			notServed = resp.Header.Get(edge.HeaderNotServed) == "1"
			egressFailed = resp.Header.Get(edge.HeaderEgressFailed) == "1"
			poolFull = resp.Header.Get(edge.HeaderPoolFull) == "1"
			compactionUnavailable = resp.Header.Get(edge.HeaderCompactionUnavailable) == "1"
			placementHdr = resp.Header.Get(edge.HeaderPlacement)
			resp.Header.Del(edge.HeaderNotServed)
			resp.Header.Del(edge.HeaderEgressFailed)
			resp.Header.Del(edge.HeaderPoolFull)
			resp.Header.Del(edge.HeaderCompactionUnavailable)
			resp.Header.Del(edge.HeaderPlacement)
		}
		if resp != nil && resp.Header.Get(edge.HeaderServeLocal) == "1" {
			// The hub's weighted draw picked this entry node: serve the
			// request here with this node's key, without a hub round trip.
			resp.Header.Del(edge.HeaderServeLocal)
			serveProvider := resp.Header.Get(edge.HeaderProviderHint)
			resp.Header.Del(edge.HeaderProviderHint)
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			servedAccount := r.Local
			if serveProvider != "" {
				servedAccount = r.Local + "/" + serveProvider
			}
			if summary, ok := decodePlacement(placementHdr); ok && summary.Selected.ID != "" {
				servedAccount = summary.Selected.ID
				if serveProvider == "" {
					if _, prov := splitAccountID(summary.Selected.ID); prov != "" {
						serveProvider = prov
					}
				}
			}
			if serveProvider != "" {
				req.Header.Set(edge.HeaderProviderHint, serveProvider)
			} else {
				req.Header.Del(edge.HeaderProviderHint)
			}
			r.update(key, func(rec *sessionRecord) {
				rec.OwnerHub = ""
				rec.HomeHub = ""
				rec.ServingKey = servedAccount
				rec.clearDirect(conversation)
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
				rec.Served[conversation] = servedAccount
				rec.LastSeen = time.Now()
			})
			if placementHdr == "" {
				log.Printf("router: %s hub placed this node; serving locally", sessionFields(key, conversation))
			} else {
				r.logPlacement(key, session, conversation, placementHdr, prevServing)
			}
			r.settlePlacement(key)
			return false
		}
		if notServed {
			// The hub refused before routing; nothing was served. Do not let
			// this attempt count as a sent conversation.
			wroteRequest = false
		}
		if wroteRequest {
			r.update(key, func(rec *sessionRecord) {
				// A restored record keeps deriving "moved" from its missing
				// hint. Writing Sent here would make a conversation this
				// process has not served look normal, and a refused placement
				// would then lose its move marker on the retry.
				if rec.SeenOnly {
					return
				}
				rec.markSent(conversation)
			})
			// The request was written to a hub, so the conversation may have
			// been served: record it, and a later process moves it instead of
			// sending its prefix to another account as a new one.
			r.observeConversation(key, conversation)
		}
		if err != nil {
			if req.Context().Err() != nil {
				// The caller canceled while the request was in flight. The hub
				// may still have served it, but it did not fail: keep the owner
				// and the link health, and do not retry on the dead context.
				// A real hub failure at the same moment is left to the next
				// request and the link poll, rather than guessed from this one.
				log.Printf("router: %s caller context done; not failing over: %v", sessionFields(key, conversation), err)
				return true
			}
			log.Printf("router: %s hub %q unreachable: %v", sessionFields(key, conversation), peer, err)
			r.SetLinkHealthy(peer, false)
			// A written request may have reached the hub and lost its
			// response, so that retry is a move. A dial failure wrote nothing
			// and may stay a first placement.
			var next string
			if wroteRequest {
				next = r.failoverToMoved(req.Context(), key, peer, conversation)
			} else {
				next = r.failoverTo(req.Context(), key, peer, conversation, "hub unreachable")
			}
			if next == "" {
				http.Error(w, "hub unreachable", http.StatusServiceUnavailable)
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
				rec.clearDirect(conversation)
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
		hop := place(r.Local, peer)
		if servedBy != "" && servedBy != peer {
			hop = place(hop, servedBy)
		}
		log.Printf("router: %s %s answered %d", sessionFields(key, conversation), hop, resp.StatusCode)

		// The moved conversation cannot be summarized. Trying the other hub
		// would only repeat the same refusal there, so this is terminal for the
		// request rather than a move to fail over.
		if compactionUnavailable {
			r.logPlacement(key, session, conversation, placementHdr, prevServing)
			r.settlePlacement(key)
			writeResponse(w, resp)
			return true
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
				orig := resp.Body
				resp.Body = multiReadCloser{Reader: io.MultiReader(bytes.NewReader(peek), orig), closer: orig}
				if poolFull || edge.ShortTermLimit(peek) {
					r.logPlacement(key, session, conversation, placementHdr, prevServing)
					r.settlePlacement(key)
					writeResponse(w, resp)
					return true
				}
			}
			// Only a marked pre-routing refusal is a proven first placement.
			// An unmarked 409 or draining 503 may be an old hub or an upstream
			// response, so it is treated as possibly served and retried as a
			// move.
			//
			// This hub answered for an account it had already placed, and the
			// client will be retried elsewhere. A retry that keeps that
			// account reports no placement of its own, so print this hub's
			// placement now. When no retry is possible the final path below
			// prints it and the duplicate is suppressed.
			r.logPlacement(key, session, conversation, placementHdr, prevServing)
			first := notServed && (resp.StatusCode == http.StatusConflict ||
				(resp.StatusCode == http.StatusServiceUnavailable &&
					(resp.Header.Get("Retry-After") != "" || egressFailed)))
			var next string
			if first {
				// The current attempt was refused before routing, but an
				// earlier written attempt may still have reached an account.
				// failoverTo is Served/Sent aware: a fresh conversation is a
				// first placement, a previously sent one is a move.
				next = r.failoverTo(req.Context(), key, peer, conversation, "hub refused before routing")
			} else {
				// The refusal carried the hub's placement: keep the account
				// it named as the serving hint, so the other hub forwards to
				// the same account instead of placing it again and reporting
				// a second move for one placement.
				r.rememberPlacementServing(key, conversation, placementHdr)
				next = r.failoverToMoved(req.Context(), key, peer, conversation)
			}
			if next != "" {
				// Retrying elsewhere: the first hub's response is not the
				// client's, so release it. When no retry is possible the body
				// is still written below with writeResponse.
				_ = resp.Body.Close()
				peer = next
				continue
			}
		}
		r.logPlacement(key, session, conversation, placementHdr, prevServing)
		r.settlePlacement(key)
		writeResponse(w, resp)
		return true
	}
	http.Error(w, "hub unavailable", http.StatusServiceUnavailable)
	return true
}

// ReportOpenDesignBlock promptly tells every connected hub over its tunnel that
// this node observed an OpenDesign window-exhaustion block, using the
// configured default deadline. The event carries only the provider name,
// detection time and effective deadline, never a key or payload.
func (r *NodeRouter) ReportOpenDesignBlock(provider string, at time.Time) {
	if at.IsZero() {
		at = time.Now()
	}
	r.reportOpenDesignBlock(provider, at, time.Time{})
}

// ReportOpenDesignBlockUntil reports a block with the effective deadline
// derived from upstream Retry-After/retryAt so shared hub state follows it.
func (r *NodeRouter) ReportOpenDesignBlockUntil(provider string, at, until time.Time) {
	if at.IsZero() {
		at = time.Now()
	}
	r.reportOpenDesignBlock(provider, at, until)
}

func (r *NodeRouter) reportOpenDesignBlock(provider string, at, until time.Time) {
	if r == nil || provider != edge.OpenDesignProviderName {
		return
	}
	if r.Local != "" {
		// Remember locally that this node's provider account is blocked so a
		// later local turn is re-placed through a hub instead of continuing
		// raw on another local provider. A later serve-local grant clears it.
		r.setLocalAccountBlocked(r.Local+"/"+provider, true)
	}
	type hubLink struct {
		id string
		tr http.RoundTripper
	}
	r.mu.Lock()
	links := make([]hubLink, 0, len(r.Links))
	for _, l := range r.Links {
		if l != nil && l.Healthy && l.Transport != nil {
			links = append(links, hubLink{id: l.ID, tr: l.Transport})
		}
	}
	r.mu.Unlock()
	payload := map[string]any{
		"provider":   provider,
		"detectedAt": at.UTC().Format(time.RFC3339Nano),
	}
	if !until.IsZero() {
		payload["blockedUntil"] = until.UTC().Format(time.RFC3339Nano)
	}
	body, _ := json.Marshal(payload)
	for _, l := range links {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			"http://"+l.id+"/status?provider_event=1", bytes.NewReader(body))
		if err != nil {
			cancel()
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := l.tr.RoundTrip(req)
		if err == nil && resp != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
		}
		cancel()
	}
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
// reason says why the old hub is being left; it is logged, never routed on.
func (r *NodeRouter) failoverTo(ctx context.Context, key, from, conversation, reason string) string {
	next, ok := r.pickHub(ctx, from)
	if !ok {
		return ""
	}
	r.update(key, func(rec *sessionRecord) {
		served := rec.Served[conversation]
		sent := rec.Sent[conversation]
		// A conversation served by the failed hub (or one sent with no serving
		// account) may have been seen there; retry as a move. A conversation
		// served by another account keeps its hint and is a normal placement.
		if served == from || (served == "" && sent) {
			rec.HomeHub = from
			rec.markMoved(conversation)
		} else {
			rec.HomeHub = next
		}
		rec.OwnerHub = next
		rec.MoveReason = reason
		rec.Epoch++
		rec.LastSeen = time.Now()
	})
	log.Printf("router: %s owner %q -> %q (old_pace=%s new_pace=%s reason=%s)",
		sessionFields(key, conversation), from, next, paceValue(r.cachedPace(from)), paceValue(r.cachedPace(next)), reason)
	return next
}

// failoverToMoved moves a record to another hub as a move: Home names the old
// owner, so the next hub summarizes before another account sees the prefix.
// It is for a hub that refused to serve the session, not one whose pool was
// merely full.
func (r *NodeRouter) failoverToMoved(ctx context.Context, key, from, conversation string) string {
	next, ok := r.pickHub(ctx, from)
	if !ok {
		return ""
	}
	r.update(key, func(rec *sessionRecord) {
		rec.HomeHub = from
		rec.OwnerHub = next
		rec.markMoved(conversation)
		rec.MoveReason = "request may have reached the hub"
		rec.Epoch++
		rec.LastSeen = time.Now()
	})
	log.Printf("router: %s moves %q -> %q (old_pace=%s new_pace=%s reason=request may have reached the hub)",
		sessionFields(key, conversation), from, next, paceValue(r.cachedPace(from)), paceValue(r.cachedPace(next)))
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

// sessionFields renders the session identity for a log line. session is the
// full affinity key, never truncated; conversation is printed only when it is
// known and differs from the affinity, so a line can be grouped by session.
func sessionFields(session, conversation string) string {
	if session == "" {
		session = conversation
	}
	if conversation == "" || conversation == session {
		return "session=" + session
	}
	return "session=" + session + " conversation=" + conversation
}

// paceValue formats a pace for a log line. A negative value means the status
// was not available without fetching it.
func paceValue(p float64) string {
	if p < 0 {
		return "unknown"
	}
	return fmt.Sprintf("%.4f", p)
}
