// Package relay moves requests between nodes.
//
// A node with no headroom asks the hub to route the request; the hub uses its
// own key or hands it to another node or to a peer hub. Either way the request
// travels at most one hop, so two nodes hitting their limits at once cannot
// bounce a request back and forth.
package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/compact"
	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/status"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

// Hub routes requests for its nodes and for a peer hub.
type Hub struct {
	edge       *edge.Edge
	spillBelow float64
	status     func(context.Context) (health.Status, bool)
	targetPct  float64

	// ID, KeyID and ClusterID identify this hub in handshakes, owner headers
	// and logs. ID defaults to the edge's configured id.
	ID        string
	KeyID     string
	ClusterID string
	SaltFP    string

	mu         sync.Mutex
	tokens     map[string]string // token -> node id
	peers      map[string]config.Peer
	links      map[string]*link // node/hub id -> session
	bySession  map[*tunnel.Session]string
	kinds      map[*tunnel.Session]string
	priority   []string
	keyIDs     map[string]string // key id -> peer id
	saltFPs    map[string]string // session-salt fingerprint -> peer id
	epochs     map[string]epochRecord
	epochOrder []string          // sessions in the order their epoch record was first seen
	affinity   map[string]string // session -> node id, "" is the hub
	order      []string          // sessions in the order they were first seen
	orderSet   map[string]bool   // sessions currently in order
	moved      map[string]bool   // session -> must be summarized on every turn
	movedOrder []string          // sessions in the order they were marked moved
	// maybe is the account a failed hinted serve may still have reached for one
	// conversation. A later turn of that conversation is summarized unless it
	// serves that same account.
	maybe      map[string]string
	maybeOrder []string
	cached     map[string]statusEntry
	compactor  *compact.Manager
	drain      hubDrain
	// Rnd is uniform in [0,1), injectable for tests. A nil value is
	// deterministic and picks the heaviest candidate.
	Rnd func() float64
	// Status answers a node's request for this hub's headroom.
	Status http.Handler
	// MaxStatusAge bounds how long a peer's status is reused. Zero keeps the
	// default statusTTL; a smaller configured freshness limit always wins.
	MaxStatusAge time.Duration
	// PlacementJournal must be installed before starting the Hub listeners.
	PlacementJournal *HubPlacementJournal
	// Now is injectable for tests; nil uses time.Now.
	Now func() time.Time
	// OpenDesignBlock is how long an OpenDesign 429 blocks placement and how
	// long a failed probe waits before the next probe. Zero uses five hours.
	OpenDesignBlock time.Duration
	// OpenDesignPeakShare and OpenDesignOffPeakShare are the OpenDesign shares
	// of new-session first placement during Beijing peak windows and other
	// hours. Zero uses their defaults (0.95 and 0.50).
	OpenDesignPeakShare    float64
	OpenDesignOffPeakShare float64
	// ProbeTimeout bounds one hub-initiated probe request. Zero uses 12s.
	ProbeTimeout time.Duration
	// ProbeClaimLease is how long a probe claim is valid. Zero uses 30s.
	ProbeClaimLease time.Duration
	// provider state shared across peer hubs
	providerMu sync.Mutex
	odStates   map[string]*openDesignAccountState
	syncWarned map[string]bool
	// last placement decision for /status
	placementMu   sync.Mutex
	lastPlacement *status.PlacementStatus
}

const (
	// statusTTL is how long a peer's status is reused.
	statusTTL = 20 * time.Minute
	// affinityCap bounds the session table so it cannot grow without limit.
	affinityCap = 8192
)

type statusEntry struct {
	s            health.Status
	key          string
	role         string
	draining     bool
	serveLocal   bool
	stale        bool
	egressFailed bool
	at           time.Time
	// providers is the additive providers[] list read from a status body. A
	// legacy node without it leaves the list empty and stays one node-level
	// placement account with no provider hint.
	providers []providerStatusEntry
}

// providerStatusEntry is one provider deployment read from a node or hub's
// additive /status providers[] list, or built from this hub's own edge.
type providerStatusEntry struct {
	Name       string
	Usable     bool
	OK         bool
	Blocked    bool
	Cooling    bool
	WeeklyFull bool
	Headroom   float64
	MonthlyPct float64
	ResetAt    time.Time
	Reason     string
	Fresh      bool
}

type epochRecord struct {
	boot  string
	epoch uint64
}

type link struct {
	sess      *tunnel.Session
	tr        http.RoundTripper
	kind      string
	accountFP string
}

// poolNode is one account's status in the hub's placement pool.
type poolNode struct {
	ID       string    `json:"id"`
	Key      string    `json:"key"`
	Role     string    `json:"role"`
	Monthly  int       `json:"monthlyPct"`
	ResetsAt time.Time `json:"resetsAt"`
	Headroom float64   `json:"headroom"`
	Pace     float64   `json:"pace"`
	Usable   bool      `json:"usable"`
	Draining bool      `json:"draining"`
}

func NewHub(e *edge.Edge, peers []config.Peer, spillBelow float64, status func(context.Context) (health.Status, bool), targetPct float64, compactor *compact.Manager) *Hub {
	h := &Hub{
		edge:       e,
		spillBelow: spillBelow,
		status:     status,
		targetPct:  targetPct,
		tokens:     map[string]string{},
		peers:      map[string]config.Peer{},
		links:      map[string]*link{},
		bySession:  map[*tunnel.Session]string{},
		kinds:      map[*tunnel.Session]string{},
		affinity:   map[string]string{},
		orderSet:   map[string]bool{},
		moved:      map[string]bool{},
		keyIDs:     map[string]string{},
		saltFPs:    map[string]string{},
		epochs:     map[string]epochRecord{},
		cached:     map[string]statusEntry{},
		compactor:  compactor,
		Rnd:        rand.Float64,
	}
	for _, p := range peers {
		h.tokens[p.Token] = p.ID
		h.peers[p.ID] = p
		h.priority = append(h.priority, p.ID)
	}
	if e != nil {
		e.SetOpenDesignBlockChecker(func(provider string) (bool, time.Time) {
			return h.openDesignAccountBlock(h.SelfID() + "/" + provider)
		})
		e.SetOpenDesignBlockDeadlineReporter(func(provider string, at, until time.Time) {
			if provider == openDesignProviderName {
				h.RecordOpenDesignBlockUntil(h.SelfID()+"/"+provider, at, until)
			}
		})
	}
	return h
}

// SelfID is the name this hub uses in the pool, logs and headers.
func (h *Hub) SelfID() string {
	if h.ID != "" {
		return h.ID
	}
	if h.edge != nil {
		if id := h.edge.ID(); id != "" {
			return id
		}
		if id := h.edge.KeyID(); id != "" {
			return id
		}
	}
	return "self"
}

func (h *Hub) selfKeyID() string {
	if h.KeyID != "" {
		return h.KeyID
	}
	if h.edge != nil {
		return h.edge.KeyID()
	}
	return ""
}

// entryOf reads a peer's status, reusing a copy until the peer cache expires.
// "" means this hub.
func (h *Hub) entryOf(ctx context.Context, id string) (statusEntry, bool) {
	if id == "" || id == h.SelfID() {
		s, ok := h.status(ctx)
		var providers []providerStatusEntry
		if h.edge != nil && h.edge.HasProvidersList() {
			providers = providerEntriesFromStatuses(h.edge.ProviderStatuses())
		}
		// A configured provider chain stays visible for placement even when
		// the legacy top-level usage snapshot is unavailable (for example an
		// OpenDesign-only node with no usage endpoint).
		if !ok && len(providers) == 0 {
			return statusEntry{}, false
		}
		e := statusEntry{
			s:            s,
			key:          h.selfKeyID(),
			role:         config.KindHub,
			draining:     h.Draining(),
			serveLocal:   !s.EgressFailed,
			stale:        s.Stale,
			egressFailed: s.EgressFailed,
			providers:    providers,
		}
		return e, true
	}
	h.mu.Lock()
	e, ok := h.cached[id]
	h.mu.Unlock()
	if ok && time.Since(e.at) < h.peerStatusTTL() {
		return e, true
	}

	e, ok = h.fetchStatus(ctx, id)
	if !ok {
		return statusEntry{}, false
	}
	h.mu.Lock()
	h.cached[id] = e
	h.mu.Unlock()
	return e, true
}

// peerStatusTTL is how long one peer's status may be reused. The configured
// freshness limit bounds it, so a peer's egress and staleness are re-read
// within minutes rather than the old fixed twenty.
func (h *Hub) peerStatusTTL() time.Duration {
	ttl := statusTTL
	if h.MaxStatusAge > 0 && h.MaxStatusAge < ttl {
		ttl = h.MaxStatusAge
	}
	return ttl
}

func (h *Hub) statusOf(ctx context.Context, id string) (health.Status, bool) {
	e, ok := h.entryOf(ctx, id)
	return e.s, ok
}

func (h *Hub) fetchStatus(ctx context.Context, id string) (statusEntry, bool) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	h.mu.Lock()
	l := h.links[id]
	h.mu.Unlock()
	if l == nil {
		return statusEntry{}, false
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+id+"/status", nil)
	if err != nil {
		return statusEntry{}, false
	}
	resp, err := l.tr.RoundTrip(req)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("hub: status %s: %v", id, err)
		}
		return statusEntry{}, false
	}
	defer resp.Body.Close()

	var v struct {
		ID         string  `json:"id"`
		Role       string  `json:"role"`
		Key        string  `json:"key"`
		OK         bool    `json:"ok"`
		Draining   bool    `json:"draining"`
		Headroom   float64 `json:"headroom"`
		Fresh      *bool   `json:"fresh"`
		ServeLocal *bool   `json:"serveLocal"`
		Egress     *struct {
			OK *bool `json:"ok"`
		} `json:"egress"`
		Windows struct {
			Monthly struct {
				Percent  int       `json:"percent"`
				ResetsAt time.Time `json:"resetsAt"`
			} `json:"monthly"`
		} `json:"windows"`
		Providers json.RawMessage `json:"providers"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		return statusEntry{}, false
	}
	providers := decodeProviderStatuses(v.Providers)
	// A legacy status with no usage snapshot is unavailable as before, but an
	// additive providers[] list is still usable on its own (for example an
	// OpenDesign-only node with no usage endpoint).
	if !v.OK && len(providers) == 0 {
		return statusEntry{}, false
	}
	role := v.Role
	if role == "" {
		h.mu.Lock()
		p := h.peers[id]
		h.mu.Unlock()
		role = p.EffectiveKind()
	}
	// A missing field means an older peer, which is still usable. Only an
	// explicit false excludes the account.
	fresh := true
	if v.Fresh != nil {
		fresh = *v.Fresh
	}
	serveLocal := true
	if v.ServeLocal != nil {
		serveLocal = *v.ServeLocal
	}
	egressOK := true
	if v.Egress != nil && v.Egress.OK != nil {
		egressOK = *v.Egress.OK
	}
	stale := !fresh
	egressFailed := !serveLocal || !egressOK
	return statusEntry{
		s: health.Status{
			MonthlyPct:   float64(v.Windows.Monthly.Percent) / 100,
			ResetAt:      v.Windows.Monthly.ResetsAt,
			Headroom:     v.Headroom,
			Stale:        stale,
			EgressFailed: egressFailed,
		},
		key:          v.Key,
		role:         role,
		draining:     v.Draining,
		serveLocal:   serveLocal,
		stale:        stale,
		egressFailed: egressFailed,
		at:           time.Now(),
		providers:    providers,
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
		e, ok := h.entryOf(r.Context(), id)
		if !ok {
			continue
		}
		name := id
		if id == "" {
			name = h.SelfID()
		}
		nodes = append(nodes, poolNode{
			ID:       name,
			Key:      e.key,
			Role:     e.role,
			Monthly:  int(e.s.MonthlyPct * 100),
			ResetsAt: e.s.ResetAt,
			Headroom: e.s.Headroom,
			Pace:     health.Pace(e.s, h.targetPct, now),
			Usable:   health.Usable(e.s, 0.02),
			Draining: e.draining,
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

// placement is one node selection and the status it was chosen with. Self is
// this hub's own status, read once while the candidate list was built, so a
// later move line can reuse it instead of asking for it again.
type placement struct {
	Node string
	// Provider is the configured provider name selected on this account, or ""
	// for a legacy node-level account. Account is the display account id
	// ("laptop/opencode-go" or a legacy node id) and Rule/Branch describe the
	// placement decision for logs and /status.
	Provider string
	Account  string
	Rule     string
	Branch   string
	// Strategy is the explicit placement strategy the request's top-level
	// model selected, or "" for the default routing. It lets placement logs
	// name the strategy even when the selected account is a legacy one.
	Strategy edge.ModelStrategy
	Entry    statusEntry
	Pace     float64
	// UsageUnknown is true when the selected provider account has no usage
	// snapshot of its own; its Pace is -1 and its metrics are not rendered.
	UsageUnknown bool
	Weight       float64
	Share        float64
	// OpenDesignShare and Window are the time-share probability and Beijing
	// window used when the OpenDesign time-share rule chose this placement.
	OpenDesignShare float64
	Window          string
	Skip            string
	Self            statusEntry
	SelfOK          bool
	SelfPace        float64
	// Candidates is every account read for this placement, including the
	// skipped source and unusable accounts, with their reasons. It is the same
	// data the candidate log lines are built from.
	Candidates []placementNode
	// Reason is the selected node's selection reason.
	Reason string
	// Kept is true when a known session stayed on its current account. A kept
	// decision is not a new placement and carries no summary.
	Kept bool
	// SawStale and SawEgress record that at least one candidate was skipped
	// because its usage was stale or its upstream egress failed. They let a
	// caller answer a readable 503 instead of a false headroom 429.
	SawStale  bool
	SawEgress bool
}

// accountDisplay returns the account id used in logs and summaries.
func (p placement) accountDisplay(selfID string) string {
	if p.Account != "" {
		return p.Account
	}
	if p.Node == "" {
		return selfID
	}
	return p.Node
}

// affinityAccount is the value stored in the hub affinity map for this
// placement. The hub's own legacy account stays "" for compatibility.
func (p placement) affinityAccount(selfID string) string {
	if p.Provider != "" {
		return p.Account
	}
	if p.Node == "" {
		return ""
	}
	return p.Node
}

// bestNode draws a node by pace weight, the hub included.
func (h *Hub) bestNode(ctx context.Context, session, conversation string) (string, bool) {
	return h.bestNodeExcept(ctx, "", session, conversation)
}

// bestNodeExcept is bestNode without skip. A request that arrived from a node
// must not be placed back on that node, even if its cached status still looks
// usable.
func (h *Hub) bestNodeExcept(ctx context.Context, skip, session, conversation string) (string, bool) {
	p, ok := h.selectNode(ctx, skip, session, conversation)
	return p.Node, ok
}

// bestNodePlacementExcept is bestNodeExcept with the selection, including this
// hub's own status read for the candidate list, so a later fallback can reuse
// that read instead of asking for it again.
func (h *Hub) bestNodePlacementExcept(ctx context.Context, skip, session, conversation string, strategy edge.ModelStrategy) (placement, bool) {
	return h.selectNodeFor(ctx, skip, session, conversation, strategy)
}

// selectNode logs one line per candidate and one line for the chosen node,
// then returns it. It runs only on placement, a move or a failover; a sticky
// session never reaches it, so the candidate list is not dumped per request.
// It applies the default routing.
func (h *Hub) selectNode(ctx context.Context, skip, session, conversation string, exclude ...string) (placement, bool) {
	return h.selectNodeFor(ctx, skip, session, conversation, edge.ModelStrategyDefault, exclude...)
}

// selectNodeFor is selectNode with the request's explicit placement strategy.
// An explicit strategy never uses the Beijing time share: OpenDesign priority
// prefers any usable OpenDesign account and OpenCode priority any usable
// OpenCode Go account at every hour, each falling back to the original
// pace-weighted pool when its preferred family is unavailable.
func (h *Hub) selectNodeFor(ctx context.Context, skip, session, conversation string, strategy edge.ModelStrategy, exclude ...string) (placement, bool) {
	now := h.now()
	best := placement{Skip: skip}
	var self statusEntry
	selfOK := false
	selfPace := -1.0
	sawStale, sawEgress := false, false

	h.mu.Lock()
	ids := append([]string{""}, h.priority...)
	h.mu.Unlock()
	fields := sessionFields(session, conversation)
	var usable []hubAccount
	var summaryCands []placementNode
	entries := make(map[string]hubAccount, len(ids)*2)
	for _, id := range ids {
		name := id
		if name == "" {
			name = h.SelfID()
		}
		// An account that just failed to serve a request is not drawn again
		// for the same one: its status can still say usable until its cooldown
		// threshold is reached, so a second draw would retry the failing
		// account instead of moving the session. It is still a candidate in
		// the summary, and its failed attempt keeps the refusal retryable: a
		// redirect that excluded the only usable account must not turn into a
		// false "out of headroom" 429.
		if id != "" && excludedID(exclude, id) && len(exclude) > 0 && !strings.Contains(strings.Join(exclude, "\x00"), "/") {
			// Legacy node-level exclusion keeps its existing behavior.
			sawEgress = true
			summaryCands = append(summaryCands, placementNode{ID: name, Reason: "egress failed; not drawn again"})
			log.Printf("hub: place candidate %s %s reason=egress failed; not drawn again", name, fields)
			continue
		}
		if skip != "" && id == skip {
			if e, ok := h.cachedEntry(id); ok {
				accts := h.accountsForEntry(id, e, now)
				for _, acct := range accts {
					pace := accountPace(acct, h.targetPct, now)
					sn := placementNodeForAccount(acct, pace, "source")
					summaryCands = append(summaryCands, sn)
					extra := ""
					if acct.provider {
						extra = " provider=" + acct.Provider
					}
					logCandidate("hub: place candidate", acct.AccountID, acct.Entry, pace, acct.usageUnknown, fields, extra, acct.Usable, "source")
				}
			} else {
				summaryCands = append(summaryCands, placementNode{ID: name, Reason: "source; status unavailable"})
				log.Printf("hub: place candidate %s %s reason=source; status unavailable", name, fields)
			}
			continue
		}
		e, ok := h.entryOf(ctx, id)
		if !ok {
			summaryCands = append(summaryCands, placementNode{ID: name, Reason: "status unavailable"})
			log.Printf("hub: place candidate %s %s reason=status unavailable", name, fields)
			continue
		}
		if id == "" {
			self, selfOK, selfPace = e, true, health.Pace(e.s, h.targetPct, now)
		}
		accts := h.accountsForEntry(id, e, now)
		if len(accts) == 0 {
			summaryCands = append(summaryCands, placementNode{ID: name, Reason: "status unavailable"})
			log.Printf("hub: place candidate %s %s reason=status unavailable", name, fields)
			continue
		}
		for _, acct := range accts {
			if accountExcluded(exclude, acct, id) {
				sawEgress = true
				summaryCands = append(summaryCands, placementNode{ID: acct.AccountID, Reason: "egress failed; not drawn again"})
				log.Printf("hub: place candidate %s %s reason=egress failed; not drawn again", acct.AccountID, fields)
				continue
			}
			pace := accountPace(acct, h.targetPct, now)
			sn := placementNodeForAccount(acct, pace, acct.Reason)
			summaryCands = append(summaryCands, sn)
			extra := ""
			if acct.provider {
				extra = " provider=" + acct.Provider
			}
			usableLog := health.Usable(acct.Entry.s, 0.02)
			if acct.provider {
				usableLog = acct.Usable
			}
			logCandidate("hub: place candidate", acct.AccountID, acct.Entry, pace, acct.usageUnknown, fields, extra, usableLog, acct.Reason)
			if acct.Reason != "" {
				if acct.Reason == "stale" || acct.Status.Stale {
					// A provider account with its own stale snapshot is skipped
					// as unusable; it still counts as stale so the refusal stays
					// the readable stale 503 instead of a false headroom 429.
					sawStale = true
				}
				if acct.Reason == "egress failed" {
					sawEgress = true
				}
				continue
			}
			entries[acct.AccountID] = acct
			usable = append(usable, acct)
		}
	}
	if len(usable) == 0 {
		return placement{Skip: skip, Candidates: summaryCands, Self: self, SelfOK: selfOK, SelfPace: selfPace, SawStale: sawStale, SawEgress: sawEgress}, false
	}
	if ctx.Err() != nil {
		// The caller left while the candidates were read; a selection now
		// would only be a placement nobody asked for.
		return placement{Skip: skip, Candidates: summaryCands, Self: self, SelfOK: selfOK, SelfPace: selfPace, SawStale: sawStale, SawEgress: sawEgress}, false
	}

	var odList, nonOD []hubAccount
	for _, a := range usable {
		if a.IsOpenDesign {
			odList = append(odList, a)
		} else {
			nonOD = append(nonOD, a)
		}
	}
	var chosen hubAccount
	var chosenWeight, chosenShare, chosenPace float64
	rule := placementRuleOriginal
	branch := placementBranchNonOpenDesign
	reason := ""
	openDesignShare := 0.0
	window := ""
	switch {
	case strategy != edge.ModelStrategyDefault:
		// An explicit strategy is time-independent: it never draws from the
		// Beijing share, so it reports no share or window. OpenDesign priority
		// prefers a usable OpenDesign account and OpenCode priority a usable
		// OpenCode Go account; either falls back to the original pace-weighted
		// pool over the remaining usable accounts.
		pick, pickBranch, _ := h.explicitStrategyPlacement(usable, strategy, now)
		chosen = pick.account
		chosenWeight = pick.weight
		chosenShare = pick.share
		chosenPace = pick.pace
		rule = string(strategy)
		branch = pickBranch
		if branch == placementBranchOpenDesign {
			reason = openDesignPriorityReason(branch)
		} else {
			reason = selectionReason(chosen.usageUnknown, chosenPace, chosenWeight, chosenShare,
				strategyReasonSuffix(strategy, branch))
		}
	case len(odList) > 0:
		// Explicit time-share branch: the explicit share wins over any separate
		// numeric 10x weight. OpenDesign ignores pace, headroom, target and
		// weekly-full usage; its sole goal is exhausting weekly quota. The
		// share follows Beijing time: peak windows 09:00-11:00 and 14:00-18:00
		// raise it; other hours lower it.
		rule = placementRuleOpenDesign
		var odShare float64
		odShare, window = h.openDesignShareAt(now)
		openDesignShare = odShare
		roll := h.rnd()
		if roll < odShare || len(nonOD) == 0 {
			branch = placementBranchOpenDesign
			chosen = odList[0]
			if len(odList) > 1 {
				idx := int(h.rnd() * float64(len(odList)))
				if idx >= len(odList) {
					idx = len(odList) - 1
				}
				chosen = odList[idx]
			}
			chosenWeight = 1
			chosenShare = 1
			chosenPace = accountPace(chosen, h.targetPct, now)
			reason = openDesignRuleReason(odShare, window)
		} else {
			branch = placementBranchNonOpenDesign
			cands := placementCandidatesFor(nonOD)
			assignPlacementWeights(cands, h.targetPct, now)
			idx := pickPlacement(cands, h.rnd())
			chosen = entries[cands[idx].ID]
			chosenWeight = cands[idx].Weight
			total := 0.0
			for _, x := range cands {
				total += x.Weight
			}
			if total > 0 {
				chosenShare = chosenWeight / total
			}
			chosenPace = accountPace(chosen, h.targetPct, now)
			reason = selectionReason(chosen.usageUnknown, chosenPace, chosenWeight, chosenShare,
				fmt.Sprintf("; rule=%s branch=%s share=%d%% window=%s", placementRuleOpenDesign, placementBranchNonOpenDesign, openDesignSharePct(odShare), window))
		}
	default:
		cands := placementCandidatesFor(nonOD)
		assignPlacementWeights(cands, h.targetPct, now)
		idx := pickPlacement(cands, h.rnd())
		chosen = entries[cands[idx].ID]
		chosenWeight = cands[idx].Weight
		total := 0.0
		for _, x := range cands {
			total += x.Weight
		}
		if total > 0 {
			chosenShare = chosenWeight / total
		}
		chosenPace = accountPace(chosen, h.targetPct, now)
		reason = selectionReason(chosen.usageUnknown, chosenPace, chosenWeight, chosenShare, "")
	}
	best = placement{
		Node:            chosen.Node,
		Provider:        chosen.Provider,
		Account:         chosen.AccountID,
		Rule:            rule,
		Branch:          branch,
		Strategy:        strategy,
		Entry:           chosen.Entry,
		Pace:            chosenPace,
		UsageUnknown:    chosen.usageUnknown,
		Weight:          chosenWeight,
		Share:           chosenShare,
		OpenDesignShare: openDesignShare,
		Window:          window,
		Skip:            skip,
		Candidates:      summaryCands,
		SawStale:        sawStale,
		SawEgress:       sawEgress,
	}
	best.Self, best.SelfOK, best.SelfPace = self, selfOK, selfPace
	bestName := chosen.AccountID
	if skip != "" {
		reason += fmt.Sprintf("; skipped source %s", skip)
	}
	best.Reason = reason
	extra := ""
	if chosen.provider || rule == placementRuleOpenDesign || strategy != edge.ModelStrategyDefault {
		if chosen.Provider != "" {
			extra = fmt.Sprintf(" provider=%s", chosen.Provider)
		}
		extra += fmt.Sprintf(" rule=%s branch=%s", rule, branch)
		if chosen.Provider != "" {
			extra += fmt.Sprintf(" hint=%s account=%s", chosen.Provider, chosen.AccountID)
		}
	}
	log.Printf("hub: place selected %s %s%s %s reason=%s",
		bestName, placementMetricsLog(best.Entry, best.Pace, best.UsageUnknown), extra, fields, reason)
	if rule == placementRuleOpenDesign {
		log.Printf("hub: place rule=%s branch=%s account=%s provider=%s hint=%s explicit open-design share=%d%% window=%s non-open-design pool=%d%% %s",
			placementRuleOpenDesign, branch, chosen.AccountID, chosen.Provider, chosen.Provider,
			openDesignSharePct(openDesignShare), window, 100-openDesignSharePct(openDesignShare), fields)
	}
	if strategy != edge.ModelStrategyDefault {
		log.Printf("hub: place rule=%s branch=%s account=%s provider=%s hint=%s time-independent %s %s",
			rule, branch, chosen.AccountID, chosen.Provider, chosen.Provider, strategy, fields)
	}
	h.recordPlacementStatus(rule, branch, chosen.AccountID, chosen.AccountID, chosen.Provider, reason)
	return best, true
}

func placementCandidatesFor(accounts []hubAccount) []placementCandidate {
	out := make([]placementCandidate, 0, len(accounts))
	for _, a := range accounts {
		// An account with no usage snapshot has unknown pace: keep it in the
		// draw at the floor weight rather than borrowing another provider's.
		out = append(out, placementCandidate{ID: a.AccountID, Status: a.Status, Known: !a.usageUnknown})
	}
	return out
}

func accountExcluded(exclude []string, acct hubAccount, rawID string) bool {
	for _, ex := range exclude {
		if ex == "" {
			continue
		}
		if ex == acct.AccountID {
			return true
		}
		if acct.provider && rawID != "" && ex == rawID {
			return true
		}
	}
	return false
}

// excludedID reports whether id is one of the accounts a placement must not
// draw again.
func excludedID(exclude []string, id string) bool {
	for _, x := range exclude {
		if x == id {
			return true
		}
	}
	return false
}

// hintUnusableReason says why a hinted serving account must not be served, or
// "" when it is usable. It applies the same health.Usable gate as placement so
// a stale or egress-failed hint falls through to a re-placement instead of
// keeping a session on it.
func hintUnusableReason(e statusEntry) string {
	switch {
	case e.s.Stale || e.stale:
		return "stale"
	case e.s.EgressFailed || e.egressFailed:
		return "egress failed"
	case !health.Usable(e.s, 0.02):
		return "unusable"
	default:
		return ""
	}
}

// rnd is the draw source. A hub built without NewHub (tests) is deterministic.
func (h *Hub) rnd() float64 {
	if h.Rnd != nil {
		return h.Rnd()
	}
	return 0
}

// cachedEntry returns a peer's cached status without fetching it.
func (h *Hub) cachedEntry(id string) (statusEntry, bool) {
	if id == "" || id == h.SelfID() {
		return statusEntry{}, false
	}
	h.mu.Lock()
	e, ok := h.cached[id]
	h.mu.Unlock()
	if !ok || time.Since(e.at) >= h.peerStatusTTL() {
		return statusEntry{}, false
	}
	return e, true
}

// cachedPace returns a node's last known pace, or -1 when no status is cached.
func (h *Hub) cachedPace(id string) float64 {
	e, ok := h.cachedEntry(id)
	if !ok {
		return -1
	}
	return health.Pace(e.s, h.targetPct, h.now())
}

// cachedAccountPace resolves a provider account's pace from the node's cached
// status without fetching it.
func (h *Hub) cachedAccountPace(account string) float64 {
	raw, _, prov, _ := h.parseAccountID(account)
	if raw == "" && prov == "" {
		return -1
	}
	e, ok := h.cachedEntry(raw)
	if !ok {
		return -1
	}
	if prov == "" {
		return health.Pace(e.s, h.targetPct, h.now())
	}
	for _, acct := range h.accountsForEntry(raw, e, h.now()) {
		if acct.Provider == prov {
			return accountPace(acct, h.targetPct, h.now())
		}
	}
	return -1
}

func logReason(reason string) string {
	if reason == "" {
		return ""
	}
	return " reason=" + reason
}

// placementRequested reports whether the entry node asked for the placement
// result. An old node never sends it, so an upgraded hub cannot hand an unknown
// internal header to an old node's client.
func placementRequested(r *http.Request) bool {
	return r != nil && r.Header.Get(edge.HeaderWantPlacement) == "1"
}

// placementSummaryFor builds the summary of one placement from the data the
// candidate list was already built from. reason overrides the selection reason
// when a caller has a more specific one.
func (h *Hub) placementSummaryFor(kind string, p placement, reason string) *placementSummary {
	s := &placementSummary{
		Owner:      h.SelfID(),
		Kind:       kind,
		Candidates: p.Candidates,
		Reason:     p.Reason,
	}
	if reason != "" {
		s.Reason = reason
	}
	name := p.accountDisplay(h.SelfID())
	if p.UsageUnknown {
		n := placementNode{ID: name, Provider: p.Provider, Hint: p.Provider}
		if p.Provider != "" {
			u := true
			n.Usable = &u
		}
		s.Selected = n
		return s
	}
	s.Selected = placementNodeMetrics(name, p.Entry, p.Pace, "")
	if p.Provider != "" {
		s.Selected.Provider = p.Provider
		s.Selected.Hint = p.Provider
		u := true
		s.Selected.Usable = &u
	}
	return s
}

// moveSummaryFor fills the old and new sides of a move or fallback summary.
func (h *Hub) moveSummaryFor(kind string, p placement, oldName string, oldPace float64, newName string, newPace float64, moveReason string) *placementSummary {
	s := h.placementSummaryFor(kind, p, "")
	if newName == "" {
		newName = h.SelfID()
	}
	s.Old = oldName
	s.New = newName
	s.MoveReason = moveReason
	if oldPace >= 0 {
		s.OldPace = &oldPace
	}
	if newPace >= 0 {
		s.NewPace = &newPace
	}
	return s
}

// fallbackSummaryFor is the summary of a first placement or move that could not
// be served by its target and was served here instead. The selected side is
// always this hub, never the peer that failed.
func (h *Hub) fallbackSummaryFor(target string, oldPace float64, candidates []placementNode, self statusEntry, selfOK bool, reason string) *placementSummary {
	s := &placementSummary{
		Owner:      h.SelfID(),
		Kind:       placementKindFallback,
		Candidates: candidates,
		Old:        target,
		New:        h.SelfID(),
		MoveReason: reason,
		Reason:     reason,
	}
	if oldPace >= 0 {
		s.OldPace = &oldPace
	}
	if selfOK {
		pace := health.Pace(self.s, h.targetPct, h.now())
		s.Selected = placementNodeMetrics(h.SelfID(), self, pace, "")
		s.NewPace = &pace
	} else {
		s.Selected = placementNode{ID: h.SelfID()}
	}
	// The hub that served is a candidate even when the decision it replaces was
	// a kept one that never read the pool: the line must still carry the
	// serving account's metrics.
	if s.Selected.ID != "" {
		found := false
		for _, c := range s.Candidates {
			if c.ID == s.Selected.ID {
				found = true
				break
			}
		}
		if !found {
			next := make([]placementNode, 0, len(s.Candidates)+1)
			next = append(next, s.Candidates...)
			s.Candidates = append(next, s.Selected)
		}
	}
	return s
}

// attachPlacement sets the placement header on a response that has not been
// written yet, when the request asked for it.
func attachPlacement(w http.ResponseWriter, r *http.Request, s *placementSummary) {
	if s == nil || !placementRequested(r) {
		return
	}
	w.Header().Set(edge.HeaderPlacement, s.encode())
}

// oldSide names the old account of a move and resolves its pace, so a move line
// and the outcome line that follows it agree on both. The new side's placement
// carries this hub's own status when it was read for the candidate list, so a
// hub-self old side reuses that one read. A peer's old pace comes from oldPace
// when the caller captured it before dropping a cache entry, and otherwise from
// the status cache only; "unknown" says the status is gone. An unknown old side
// is never named as this hub.
func (h *Hub) oldSide(old string, oldKnown bool, oldPace float64, p placement) (string, float64) {
	oldName := old
	raw, _, prov, canonical := h.parseAccountID(old)
	if !oldKnown {
		oldName = "unknown"
	} else if oldName == "" {
		oldName = h.SelfID()
	} else {
		oldName = canonical
	}
	if oldPace < 0 && oldKnown {
		if raw == "" {
			if p.SelfOK {
				if prov == "" {
					oldPace = p.SelfPace
				} else {
					// A hub-self provider account resolves its own pace from
					// the placement's self status read, not the legacy self
					// pace of possibly another provider.
					oldPace = -1
					for _, acct := range h.accountsForEntry("", p.Self, h.now()) {
						if acct.Provider == prov {
							oldPace = accountPace(acct, h.targetPct, h.now())
							break
						}
					}
				}
			}
		} else {
			oldPace = h.cachedAccountPace(oldName)
		}
	}
	return oldName, oldPace
}

// logNodeMove logs an old -> new placement with both paces and returns the old
// side as logged, for a later outcome line about the same move, plus the
// summary the entry node prints.
func (h *Hub) logNodeMove(session, conversation, old string, oldKnown bool, oldPace float64, p placement, reason string) (string, float64, *placementSummary) {
	oldName, oldPace := h.oldSide(old, oldKnown, oldPace, p)
	newName := p.accountDisplay(h.SelfID())
	if oldPace < 0 {
		reason += "; old status unavailable"
	}
	if oldKnown && oldName == newName {
		reason = "kept current node; " + reason
	}
	log.Printf("hub: place %s move %s -> %s old_pace=%s new_pace=%s reason=%s",
		sessionFields(session, conversation), oldName, newName, paceValue(oldPace), paceValue(p.Pace), reason)
	s := h.moveSummaryFor(placementKindMove, p, oldName, oldPace, newName, p.Pace, reason)
	return oldName, oldPace, s
}

// targetFor keeps a session where it is while that node has room, and draws a
// new one by pace weight. skip is the request's source, which must not be
// selected; passing it here keeps selection and its log single-pass.
func (h *Hub) targetFor(ctx context.Context, session, conversation, skip string) (string, bool) {
	key := placementKey(session, conversation, false)
	p, ok := h.targetPlacementFor(ctx, key, session, conversation, skip)
	if ok {
		// This is the selection-only helper tests use; a real route remembers
		// only after the selected account actually serves.
		h.remember(key, p.Node)
	}
	return p.Node, ok
}

// targetPlacementFor is targetFor with the placement, so a caller that may fall
// back can reuse the hub's own status instead of reading it again. placement is
// the affinity key (a subagent has its own) and session/conversation are the
// values to log. It applies the default routing to any new selection.
func (h *Hub) targetPlacementFor(ctx context.Context, affinityKey, session, conversation, skip string) (placement, bool) {
	return h.targetPlacementForStrategy(ctx, affinityKey, session, conversation, skip, edge.ModelStrategyDefault)
}

// targetPlacementForStrategy is targetPlacementFor with the request's explicit
// placement strategy for the selection it may make. A known session that can
// stay on its current account is kept before any strategy applies: only a
// placement decision the strategy guides changes which account it prefers.
func (h *Hub) targetPlacementForStrategy(ctx context.Context, affinityKey, session, conversation, skip string, strategy edge.ModelStrategy) (placement, bool) {
	h.mu.Lock()
	cur, known := h.affinity[affinityKey]
	h.mu.Unlock()
	curRaw, curDisplay, curProv, _ := h.parseAccountID(cur)
	if known && (skip == "" || curRaw != skip) {
		// Drain only steers new sessions; an existing session stays put. A
		// node that is also the request source cannot be kept: route drops a
		// target equal to the source, so skip the kept log and let the single
		// selectNode pass below exclude the source itself.
		if e, ok := h.entryOf(ctx, curRaw); ok {
			accts := h.accountsForEntry(curRaw, e, h.now())
			for i := range accts {
				acct := accts[i]
				if acct.Provider != curProv {
					continue
				}
				usable := health.Usable(e.s, 0.02)
				if acct.provider {
					usable = acct.Usable
				}
				if !usable {
					break
				}
				p := accountPace(acct, h.targetPct, h.now())
				if ctx.Err() == nil {
					// A canceled caller gets no keep outcome line for a request
					// that will not be served; the placement itself is unchanged,
					// matching selectNode's guard on its selected line.
					name := acct.AccountID
					if !acct.provider && name == "" {
						name = curDisplay
					}
					extra := ""
					if acct.provider {
						extra = fmt.Sprintf(" provider=%s hint=%s", acct.Provider, acct.Provider)
					}
					log.Printf("hub: place kept %s %s%s %s reason=current node usable",
						name, placementMetricsLog(acct.Entry, p, acct.usageUnknown), extra,
						sessionFields(session, conversation))
				}
				kept := placement{
					Node: acct.Node, Provider: acct.Provider, Account: acct.AccountID,
					Entry: acct.Entry, Pace: p, UsageUnknown: acct.usageUnknown,
					Skip: skip, Kept: true, Reason: "current node usable",
				}
				if acct.Node == "" && acct.Provider == "" {
					kept.Self, kept.SelfOK, kept.SelfPace = e, true, p
				}
				return kept, true
			}
		}
	}

	p, ok := h.selectNodeFor(ctx, skip, session, conversation, strategy)
	if !ok {
		// Keep the selection's diagnostics: route needs SawStale/SawEgress to
		// answer a readable 503 instead of a false headroom 429.
		return p, false
	}
	if ctx.Err() != nil {
		// A canceled caller must not move the session's affinity.
		return p, false
	}
	return p, true
}

func (h *Hub) remember(session, node string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.orderSet == nil {
		h.orderSet = map[string]bool{}
	}
	if !h.orderSet[session] {
		h.orderSet[session] = true
		h.order = append(h.order, session)
		if len(h.order) > affinityCap {
			oldest := h.order[0]
			h.order = h.order[1:]
			delete(h.orderSet, oldest)
			delete(h.affinity, oldest)
		}
	}
	h.affinity[session] = node
}

func (h *Hub) forget(session string) {
	// Keep the session's place in order: a later remember is a move, not a
	// new session, so repeated moves must not append duplicate entries.
	h.mu.Lock()
	delete(h.affinity, session)
	h.mu.Unlock()
}

// movedKey names the (session, conversation) pair. A missing conversation id
// falls back to the session, so a legacy node keeps session-level behavior.
func movedKey(session, conversation string) string {
	if conversation == "" {
		return session
	}
	return session + "\x00" + conversation
}

// placementKey names the affinity/epoch record for a conversation. The main
// conversation keeps the session key; a subagent gets its own record so its
// owner and epoch do not follow the parent. A legacy request without a
// conversation id also keeps the session key.
func placementKey(session, conversation string, subagent bool) string {
	if subagent && conversation != "" {
		return movedKey(session, conversation)
	}
	return session
}

// markMoved remembers that this conversation has changed accounts at least
// once. Every later turn of that conversation is summarized again; a new
// conversation under the same affinity is still a first placement.
func (h *Hub) markMoved(session, conversation string) {
	key := movedKey(session, conversation)
	if key == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.moved == nil {
		h.moved = map[string]bool{}
	}
	if h.moved[key] {
		return
	}
	h.moved[key] = true
	h.movedOrder = append(h.movedOrder, key)
	if len(h.movedOrder) > affinityCap {
		oldest := h.movedOrder[0]
		h.movedOrder = h.movedOrder[1:]
		delete(h.moved, oldest)
	}
}

// sessionMoved reports whether a conversation has moved accounts.
func (h *Hub) sessionMoved(session, conversation string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.moved[movedKey(session, conversation)]
}

// recordMaybeServed remembers that account may have received this conversation
// even though it did not serve: a peer that was sent the request and then
// failed. A later turn of the conversation must be summarized before any other
// account sees the prefix, but may stay raw on that same account.
func (h *Hub) recordMaybeServed(session, conversation, account string) {
	key := movedKey(session, conversation)
	if key == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.maybe == nil {
		h.maybe = map[string]string{}
	}
	if _, ok := h.maybe[key]; !ok {
		h.maybeOrder = append(h.maybeOrder, key)
		if len(h.maybeOrder) > affinityCap {
			oldest := h.maybeOrder[0]
			h.maybeOrder = h.maybeOrder[1:]
			delete(h.maybe, oldest)
		}
	}
	h.maybe[key] = account
}

// maybeServed reports the account a failed hinted serve may have reached for
// this conversation, or "".
func (h *Hub) maybeServed(session, conversation string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.maybe[movedKey(session, conversation)]
}

// prepare returns the body to send to the account that will serve the request.
// A move off another account is summarized first; a session that already has a
// summary keeps it on later turns, while any other arrival, such as a model
// switched by hand, keeps its full prefix.
//
// A moved request that cannot be summarized is refused with 503: the original
// prefix must never reach a second account. The refusal is terminal for the
// request; a router must not retry it on another hub, where it would fail the
// same way and produce a 503 loop.
//
// A moved request with nothing to summarize is different: the whole body is the
// verbatim tail a normal move forwards raw, so it is forwarded unchanged. That
// is what a client-side compaction hands over, and refusing it would leave the
// conversation unable to grow past the tail: a permanent 503 loop.
func refuseMoved(w http.ResponseWriter, msg string) {
	w.Header().Set(edge.HeaderNotServed, "1")
	w.Header().Set(edge.HeaderCompactionUnavailable, "1")
	http.Error(w, msg, http.StatusServiceUnavailable)
}

func (h *Hub) prepare(w http.ResponseWriter, r *http.Request, session, conversation string, body []byte, moved bool) ([]byte, bool) {
	fields := sessionFields(session, conversation)
	if h.compactor == nil {
		if moved {
			log.Printf("hub: %s moved request but no compactor configured; refusing", fields)
			refuseMoved(w, "compaction unavailable for a moved session")
			return nil, false
		}
		return body, true
	}
	next, err := h.compactor.Prepare(r.Context(), conversation, body, moved)
	switch {
	case errors.Is(err, compact.ErrNothingToSummarize):
		// There is no earlier prefix to hide: the body is all tail, and the
		// move sends that verbatim anyway.
		log.Printf("hub: %s moved request has nothing to summarize; forwarding it verbatim", fields)
		return body, true
	case errors.Is(err, compact.ErrQuota):
		if moved {
			log.Printf("hub: %s compaction skipped, token plan is low; refusing a moved request", fields)
			refuseMoved(w, "compaction unavailable for a moved session")
			return nil, false
		}
		return body, true
	case errors.Is(err, compact.ErrBadRequest):
		log.Printf("hub: %s bad request body: %v", fields, err)
		http.Error(w, "malformed request body", http.StatusBadRequest)
	case err != nil:
		if moved {
			log.Printf("hub: %s compaction failed: %v; refusing a moved request", fields, err)
			refuseMoved(w, "compaction failed for a moved session")
			return nil, false
		}
		log.Printf("hub: %s compaction failed: %v; forwarding the original", fields, err)
		return body, true
	default:
		if moved && bytes.Equal(next, body) {
			// A compactor that rewrote nothing did not say why. The manager
			// reports ErrNothingToSummarize when the body is all tail; this is
			// the safety net for any other one, so nothing raw is forwarded.
			log.Printf("hub: %s moved request could not be summarized; refusing", fields)
			refuseMoved(w, "compaction unavailable for a moved session")
			return nil, false
		}
		return next, true
	}
	return nil, false
}

// ServeSession handles one node or peer-hub tunnel until it closes.
func (h *Hub) ServeSession(sess *tunnel.Session) error {
	defer func() {
		h.mu.Lock()
		id := h.bySession[sess]
		delete(h.bySession, sess)
		delete(h.kinds, sess)
		if id != "" {
			if l := h.links[id]; l != nil && l.sess == sess {
				delete(h.links, id)
			}
		}
		h.mu.Unlock()
	}()
	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.serve(w, r, sess)
		}),
		ReadHeaderTimeout: 10 * time.Second,
	}
	h.TrackDrainResponses(server)
	return sess.ServeServer(server)
}

func (h *Hub) serve(w http.ResponseWriter, r *http.Request, sess *tunnel.Session) {
	if r.URL.Path == "/hello" {
		h.hello(w, r, sess)
		return
	}
	// The tunnel is the authenticated source, so no source header is needed.
	source := h.sourceOf(sess)
	if source == "" {
		http.Error(w, "hello first", http.StatusUnauthorized)
		return
	}
	switch r.URL.Path {
	case "/status":
		kind := h.kindOf(sess)
		if r.URL.Query().Get("provider_state") == "1" {
			if kind != config.KindHub {
				http.Error(w, "provider state sync is hub-only", http.StatusForbidden)
				return
			}
			h.handleProviderStateSync(w, r, source)
			return
		}
		if r.URL.Query().Get("provider_event") == "1" {
			if kind != config.KindNode {
				http.Error(w, "provider event is node-only", http.StatusForbidden)
				return
			}
			h.handleProviderEvent(w, r, source)
			return
		}
		if r.URL.Query().Get("provider_probe") == "1" {
			// A peer hub can host a provider account too; probe it on that
			// hub's own edge over the authenticated hub tunnel.
			if kind != config.KindHub {
				http.Error(w, "provider probe control is hub-only", http.StatusForbidden)
				return
			}
			h.handleProviderProbe(w, r)
			return
		}
		if h.Status == nil {
			http.NotFound(w, r)
			return
		}
		h.Status.ServeHTTP(w, r)
	case "/healthz":
		h.edge.ServeHTTP(w, r)
	default:
		if !h.admitInference(w, true) {
			return
		}
		defer h.finishInferenceResponse(r)
		if h.kindOf(sess) == config.KindHub {
			h.serveDirect(w, r, source)
			return
		}
		h.route(w, r, sess)
	}
}

// sourceOf returns the node or hub id that owns a tunnel, or "" before /hello.
func (h *Hub) sourceOf(sess *tunnel.Session) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.bySession[sess]
}

// kindOf returns the configured peer kind that owns a tunnel.
func (h *Hub) kindOf(sess *tunnel.Session) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.kinds[sess]
}

func (h *Hub) hello(w http.ResponseWriter, r *http.Request, sess *tunnel.Session) {
	var msg HelloInfo
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&msg); err != nil {
		http.Error(w, "bad hello", http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	want, known := h.tokens[msg.Token]
	peer, configured := h.peers[msg.ID]
	h.mu.Unlock()
	if !known || want != msg.ID {
		log.Printf("hub: rejected hello from %q", msg.ID)
		http.Error(w, "unknown node or token", http.StatusUnauthorized)
		return
	}
	if msg.ID == h.SelfID() {
		http.Error(w, "cannot peer with this hub itself", http.StatusUnauthorized)
		return
	}
	if configured {
		kind := peer.EffectiveKind()
		switch {
		case kind == config.KindHub && msg.Role != config.KindHub:
			log.Printf("hub: rejected hello from %q: expected role hub", msg.ID)
			http.Error(w, "peer role does not match kind hub", http.StatusUnauthorized)
			return
		case kind == config.KindNode && msg.Role == config.KindHub:
			log.Printf("hub: rejected hello from %q: unexpected role hub", msg.ID)
			http.Error(w, "peer role does not match kind node", http.StatusUnauthorized)
			return
		}
	}
	if msg.ClusterID != "" && h.ClusterID != "" && msg.ClusterID != h.ClusterID {
		log.Printf("hub: rejected hello from %q: cluster mismatch", msg.ID)
		http.Error(w, "cluster mismatch", http.StatusUnauthorized)
		return
	}

	h.mu.Lock()
	if msg.KeyID != "" && msg.KeyID == h.selfKeyID() {
		h.mu.Unlock()
		log.Printf("hub: rejected hello from %q: key_id %q belongs to this hub", msg.ID, msg.KeyID)
		http.Error(w, "key_id belongs to this hub", http.StatusUnauthorized)
		return
	}
	if msg.SaltFP != "" && h.SaltFP != "" && msg.SaltFP == h.SaltFP {
		h.mu.Unlock()
		log.Printf("hub: rejected hello from %q: session salt belongs to this hub", msg.ID)
		http.Error(w, "session salt belongs to this hub", http.StatusUnauthorized)
		return
	}
	if owner, ok := h.keyIDs[msg.KeyID]; ok && msg.KeyID != "" && owner != msg.ID {
		h.mu.Unlock()
		log.Printf("hub: rejected hello from %q: key_id %q already used by %q", msg.ID, msg.KeyID, owner)
		http.Error(w, "key_id already in use", http.StatusUnauthorized)
		return
	}
	if owner, ok := h.saltFPs[msg.SaltFP]; ok && msg.SaltFP != "" && owner != msg.ID {
		h.mu.Unlock()
		log.Printf("hub: rejected hello from %q: session salt already used by %q", msg.ID, owner)
		http.Error(w, "session salt already in use", http.StatusUnauthorized)
		return
	}
	if msg.KeyID != "" {
		h.keyIDs[msg.KeyID] = msg.ID
	}
	if msg.SaltFP != "" {
		h.saltFPs[msg.SaltFP] = msg.ID
	}
	kind := peer.EffectiveKind()
	if !configured {
		kind = config.KindNode
	}
	var stale *tunnel.Session
	if old := h.links[msg.ID]; old != nil && old.sess != sess {
		delete(h.bySession, old.sess)
		delete(h.kinds, old.sess)
		stale = old.sess
	}
	h.links[msg.ID] = &link{sess: sess, tr: sess.Transport(), kind: kind, accountFP: msg.AccountFP}
	h.bySession[sess] = msg.ID
	h.kinds[sess] = kind
	h.mu.Unlock()
	if stale != nil {
		log.Printf("hub: replaced stale link for %q", msg.ID)
		_ = stale.Close()
	}

	switch kind {
	case config.KindHub:
		log.Printf("hub: peer %q connected", msg.ID)
	default:
		log.Printf("hub: node %q connected", msg.ID)
	}
	w.Header().Set("Content-Type", "application/json")
	reply := helloReply{ID: h.SelfID()}
	if kind == config.KindHub && validPlacementDigest(msg.AccountFP) {
		reply.AccountFP = h.edge.AccountFingerprint()
	}
	_ = json.NewEncoder(w).Encode(reply)
	if kind == config.KindHub {
		peerID := msg.ID
		go func() {
			time.Sleep(20 * time.Millisecond)
			h.syncProviderStateWith(peerID)
		}()
	}
}

// poolFull marks the hub's own out-of-headroom 429 so a node passes it through
// instead of retrying it as a moved account failure.
func poolFull(w http.ResponseWriter) {
	w.Header().Set(edge.HeaderPoolFull, "1")
	http.Error(w, "every node is out of headroom", http.StatusTooManyRequests)
}

// refuseUnavailable answers placement when no account is usable. If any
// candidate was skipped for a stale snapshot or failed egress, the refusal is a
// readable 503 with the retry markers: the client should reach another hub, and
// a headroom 429 would be false. Pure headroom exhaustion keeps poolFull.
func refuseUnavailable(w http.ResponseWriter, p placement) {
	if p.SawStale || p.SawEgress {
		w.Header().Set(edge.HeaderNotServed, "1")
		w.Header().Set(edge.HeaderEgressFailed, "1")
		http.Error(w, "no account is currently usable: status stale or upstream egress failed", http.StatusServiceUnavailable)
		return
	}
	poolFull(w)
}

// route sends a relayed request to the node or hub that should serve it.
func (h *Hub) route(w http.ResponseWriter, r *http.Request, sess *tunnel.Session) {
	// A canceled caller is gone: reading and placing its request would only
	// mutate session state for a response nobody reads.
	if r.Context().Err() != nil {
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// Routing and compaction work on plain JSON. A node normally sends plain
	// bytes already, but an older or direct sender may gzip them.
	body = edge.DecodeRequestBody(r.Header, body)
	// The request's top-level model selects a placement strategy. The hub
	// derives it from the body itself, so it reaches every placement decision
	// this request makes without a new wire header and cannot be forged.
	strategy := edge.ModelStrategyFromBody(body)
	r.Header.Del("Authorization")
	r.Header.Del(legacyRelay)
	// A node cannot ask for a provider hint directly; only this hub sets it
	// when dispatching to a selected provider account.
	r.Header.Del(edge.HeaderProviderHint)
	conversation := edge.Conversation(r.Header, h.edge.SessionHeader())
	subagent := edge.Subagent(r.Header)

	// A request may arrive from an older node that still forwards the
	// originating client's identity. Replace it before this hub routes to a
	// peer; the peer will present its own identity at its final egress.
	h.edge.ApplyClientIdentity(r.Header)
	session := r.Header.Get(h.edge.SessionHeader())
	if session == "" {
		session = conversation
	}
	affinityKey := placementKey(session, conversation, subagent)
	source := h.sourceOf(sess)

	// The node names the hub it believes owns this session. A request for
	// another owner is refused rather than served or re-routed: exactly one
	// hub owns a session.
	if owner := r.Header.Get(edge.HeaderOwner); owner != "" && owner != h.SelfID() {
		log.Printf("hub: wrong owner %q for %s (this is %s)", owner, sessionFields(session, conversation), h.SelfID())
		w.Header().Set(edge.HeaderNotServed, "1")
		http.Error(w, "session is owned by another hub", http.StatusConflict)
		return
	}

	// A node must not forge the hop marker; only a hub peer sets it and that
	// path is serveDirect.
	r.Header.Del(edge.HeaderHop)
	newConversation := r.Header.Get(edge.HeaderNewConversation) == "1"
	r.Header.Del(edge.HeaderNewConversation)
	epochOK, malformed, bootChanged := h.acceptEpoch(affinityKey, r.Header.Get(edge.HeaderEpoch))
	if malformed {
		http.Error(w, "malformed epoch", http.StatusBadRequest)
		return
	}
	if !epochOK {
		w.Header().Set(edge.HeaderNotServed, "1")
		http.Error(w, "stale epoch", http.StatusConflict)
		return
	}
	if bootChanged {
		// A restarted node lost its per-conversation state. Do not trust its
		// new-conversation marker; an existing affinity must be re-summarized.
		newConversation = false
		log.Printf("hub: node boot changed for %s; ignoring new-conversation marker", sessionFields(session, conversation))
	}

	hint := r.Header.Get(edge.HeaderServedBy)
	home := r.Header.Get(edge.HeaderHome)
	explicitMoved := edge.Moved(r.Header)
	// A direct-switch marker says the account changed because of a rate or
	// allowance limit; the conversation then keeps its current representation.
	explicitDirect := edge.DirectSwitch(r.Header)
	journalRequiresMove := false
	sourceAccount := ""
	if j := h.PlacementJournal; j != nil {
		if session == "" {
			refuseMoved(w, "hub placement requires a session or conversation identity")
			return
		}
		if !j.healthy() {
			refuseMoved(w, "hub placement state unavailable")
			return
		}
		h.mu.Lock()
		if l := h.links[source]; l != nil && l.sess == sess {
			sourceAccount = l.accountFP
		}
		h.mu.Unlock()
		entry, found := j.lookup(movedKey(session, conversation))
		if found {
			account, same := h.restoredPlacementAccount(r.Context(), entry)
			_, _, _, hintCanon := h.parseAccountID(hint)
			switch {
			case same && (hint == "" || hintCanon == account) && (home == "" || home == h.SelfID()):
				hint = account
			case entry.account == "" && hint != "":
				// A row from before account fingerprints were announced: it
				// names no account, but the entry node names the peer that
				// served it. Keep that hint and let the next reserve rewrite the
				// row; forcing a move here would refuse every short conversation
				// on that peer forever.
				log.Printf("hub: place %s placement evidence has no account; keeping the entry hint", sessionFields(session, conversation))
			default:
				journalRequiresMove = true
			}
			newConversation = false
		} else {
			newConversation = newConversation && validPlacementDigest(sourceAccount) &&
				hint == "" && home == "" && r.Header.Get(edge.HeaderOwner) == h.SelfID() &&
				r.Header.Get(edge.HeaderEpoch) != ""
			journalRequiresMove = !newConversation
			if newConversation && !explicitMoved {
				r = r.WithContext(context.WithValue(r.Context(), firstPlacementContext{}, true))
			}
		}
	}
	if explicitMoved && !explicitDirect {
		// A direct switch does not mark the conversation moved: its later turns
		// stay raw while the new account is usable.
		h.markMoved(session, conversation)
	}
	// Once an existing conversation has changed accounts, every later turn is
	// summarized again. A cached summary is reused; an evicted one is rebuilt,
	// so the new account never receives a raw prefix it has not seen. A new
	// conversation under the same affinity is still a first placement.
	previouslyMoved := explicitMoved || h.sessionMoved(session, conversation)
	// An unavailable proof can become valid when its account reconnects.
	// Require a summary for this attempt without recording an unsent move.
	moved := previouslyMoved || journalRequiresMove
	// maybe names an account that a failed hinted serve may still have reached
	// for this conversation even though it did not serve. Serving any other
	// account must summarize first; serving this one may stay raw.
	maybe := h.maybeServed(session, conversation)

	// A draining hub still serves existing conversations and hub egress, but a
	// new conversation is told to try the other hub. A new subagent under a
	// known parent is still new, so it does not inherit the parent's placement.
	h.mu.Lock()
	_, knownPlacement := h.affinity[affinityKey]
	h.mu.Unlock()
	if h.steeringNewSessions() && !knownPlacement && hint == "" && !moved {
		w.Header().Set("Retry-After", "30")
		w.Header().Set(edge.HeaderNotServed, "1")
		http.Error(w, "hub is draining", http.StatusServiceUnavailable)
		return
	}

	if hint != "" {
		oldPace := -1.0
		excludedHint := ""
		hintAllowance := false
		hintRaw, hintDisplay, hintProv, hintCanon := h.parseAccountID(hint)
		// Serve-local grant when the hint names an account on the request
		// source. The grant carries the provider hint so the source node serves
		// with exactly that provider.
		if h.PlacementJournal != nil && source != "" && hintRaw == source && !moved &&
			(maybe == "" || h.sameAccount(maybe, hintCanon)) {
			if acct, _, ok := h.lookupAccount(r.Context(), source, hintProv); ok {
				usable := health.Usable(acct.Entry.s, 0.02)
				reason := hintUnusableReason(acct.Entry)
				if acct.provider {
					usable = acct.Usable
					reason = acct.Reason
				}
				if acct.Entry.serveLocal && usable {
					p := placement{
						Node: acct.Node, Provider: acct.Provider, Account: acct.AccountID,
						Entry: acct.Entry, Pace: accountPace(acct, h.targetPct, h.now()),
						UsageUnknown: acct.usageUnknown,
					}
					h.grantPlacementLocal(w, r, session, conversation, affinityKey, sourceAccount, p)
					return
				}
				if reason != "" {
					log.Printf("hub: place %s not kept %s reason=%s", sessionFields(session, conversation), hintDisplay, reason)
					hintAllowance = hintAllowance || acct.allowanceLimited
				}
			}
		}
		if hintRaw == "" {
			// A stale, blocked or egress-failed snapshot must not keep a
			// session on this account: fall through to the re-placement below,
			// which draws a fresh account (or refuses with the reason). A peer
			// that may already have the prefix forces a summary for this
			// account.
			selfMoved := moved || maybe != ""
			acct, _, known := h.lookupAccount(r.Context(), "", hintProv)
			if known {
				reason := hintUnusableReason(acct.Entry)
				if acct.provider {
					reason = acct.Reason
				}
				if reason != "" {
					log.Printf("hub: place %s not kept %s reason=%s", sessionFields(session, conversation), hintDisplay, reason)
					hintAllowance = hintAllowance || acct.allowanceLimited
				} else {
					served, why := h.serveHere(w, r, session, conversation, body, selfMoved, nil, false, hintProv)
					if served {
						if selfMoved {
							h.markMoved(session, conversation)
						}
						h.remember(affinityKey, storedAffinity(hintCanon, h.SelfID()))
					} else {
						log.Printf("hub: place %s not served %s reason=%s", sessionFields(session, conversation), hintDisplay, why)
					}
					return
				}
			} else if hintProv != "" {
				log.Printf("hub: place %s not kept %s reason=%s", sessionFields(session, conversation), hintDisplay, "provider unavailable")
			} else {
				// An unknown legacy status is not proof of a bad account; keep
				// the old hint behavior.
				served, why := h.serveHere(w, r, session, conversation, body, selfMoved, nil, false)
				if served {
					if selfMoved {
						h.markMoved(session, conversation)
					}
					h.remember(affinityKey, "")
				} else {
					log.Printf("hub: place %s not served %s reason=%s", sessionFields(session, conversation), hintDisplay, why)
				}
				return
			}
		} else if hintRaw != source {
			if acct, e, ok := h.lookupAccount(r.Context(), hintRaw, hintProv); ok {
				reason := hintUnusableReason(e)
				if acct.provider {
					reason = acct.Reason
				}
				if reason != "" {
					// Keep the cached entry so the re-placement skips it with
					// the same reason instead of serving a session on an
					// account nothing knows enough about.
					log.Printf("hub: place %s not kept %s reason=%s", sessionFields(session, conversation), hintDisplay, reason)
					hintAllowance = hintAllowance || acct.allowanceLimited
				} else {
					hintMoved := moved || (maybe != "" && !h.sameAccount(maybe, hintCanon))
					handled, sent, why := h.servePeer(w, r, session, conversation, body, hintRaw, hintMoved, e.role == config.KindHub, nil, false, hintProv)
					if handled {
						if sent {
							if hintMoved {
								h.markMoved(session, conversation)
							}
							h.remember(affinityKey, storedAffinity(hintCanon, h.SelfID()))
						} else {
							// prepare refused: nothing was sent and no account
							// saw the body. The conversation is still on its old
							// account, so neither remember a new one nor mark it
							// moved here.
							log.Printf("hub: place %s not served %s reason=%s", sessionFields(session, conversation), hintDisplay, why)
						}
						return
					}
					// The hinted account did not serve. It may still have
					// received the request; a later turn must summarize only if
					// the re-placement actually serves another account, so the
					// move is marked by the serve below and not here. A refused
					// re-placement leaves the conversation on the old account,
					// which is exactly where it can recover raw. Remember which
					// account may have it, so another conversation of the same
					// session cannot later make it look safe elsewhere.
					if sent {
						h.recordMaybeServed(session, conversation, hintCanon)
					}
					oldPace = h.cachedAccountPace(hintCanon)
					h.mu.Lock()
					delete(h.cached, hintRaw)
					h.mu.Unlock()
					excludedHint = hintCanon
					log.Printf("hub: place %s not served %s reason=%s", sessionFields(session, conversation), hintDisplay, why)
				}
			}
		}
		// The serving account is gone or unusable. A rate-limit switch between
		// OpenCode and another provider is forwarded as it stands; every other
		// cause summarizes before another key sees the prefix. Do not mark the
		// move yet: if placement is refused, no account has served and the old
		// account keeps its affinity.
		if r.Context().Err() != nil {
			// The caller left during the lookup: an unreachable status is not
			// proof that the account is gone, so keep its affinity.
			return
		}
		// Keep the old affinity until another account actually serves: a
		// successful serve overwrites it through remember, and a refused
		// re-placement must leave the conversation on the account that has it.
		// Dropping it here would lose the only record that the conversation
		// was served, so a later turn without a Served-By hint would look like
		// a new session and could send its raw prefix to another account.
		var exclude []string
		if excludedHint != "" {
			exclude = append(exclude, excludedHint)
		}
		h.placeMovedFor(w, r, session, conversation, body, source, hintCanon, true, oldPace, hintAllowance || explicitDirect, strategy, exclude...)
		return
	}

	if moved || (home != "" && home != h.SelfID()) {
		h.mu.Lock()
		prev, prevKnown := h.affinity[affinityKey]
		h.mu.Unlock()
		// Home names the previous owner hub, not necessarily the serving
		// account. When it names this hub, the affinity account is still the
		// old side (a Home of this hub alone is the restart case: no affinity
		// survived, so the hub itself was serving). Only a missing Home and no
		// affinity leaves the old side unknown.
		old := ""
		oldKnown := true
		switch {
		case home != "" && home != h.SelfID():
			old = home
		case home == h.SelfID() && prevKnown:
			old = prev
		case home == h.SelfID() && !prevKnown:
			old = h.SelfID()
		case prevKnown:
			old = prev
		default:
			oldKnown = false
		}
		if previouslyMoved || (home != "" && home != h.SelfID()) {
			h.forget(affinityKey)
		}
		h.placeMovedFor(w, r, session, conversation, body, source, old, oldKnown, -1, explicitDirect, strategy)
		return
	}

	h.mu.Lock()
	prev, known := h.affinity[affinityKey]
	h.mu.Unlock()
	if known && bootChanged {
		moved = true
	}
	if known {
		p, ok := h.targetPlacementForStrategy(r.Context(), affinityKey, session, conversation, source, strategy)
		if !ok || p.Node == source {
			if !ok {
				refuseUnavailable(w, p)
				return
			}
			p, ok = h.bestNodePlacementExcept(r.Context(), source, session, conversation, strategy)
			if !ok {
				refuseUnavailable(w, p)
				return
			}
		}
		// The hub already placed this conversation, but the node sent no serving
		// hint. Re-placing it on a different account is a move: summarize (or
		// refuse) before another account sees the raw prefix. A direct marker
		// that crosses the OpenCode boundary keeps the conversation instead.
		// A new conversation under a known affinity is still a first placement:
		// only the session-level target change is not enough to call it moved.
		fromName, fromPace := h.oldSide(prev, true, -1, p)
		targetMoved := moved || (!h.sameAccount(prev, p.Account) && !newConversation) || (maybe != "" && !h.sameAccount(maybe, p.Account))
		direct := explicitDirect && crossesOpencodeSwitch(prev, p.Account)
		var summary *placementSummary
		if !p.Kept {
			kind := placementKindFirst
			moveReason := ""
			if targetMoved {
				kind = placementKindMove
				moveReason = "serving account moved"
			}
			summary = h.placementSummaryFor(kind, p, "")
			if kind == placementKindMove {
				summary = h.moveSummaryFor(kind, p, fromName, fromPace, summary.Selected.ID, p.Pace, moveReason)
			}
		}
		h.serveTarget(w, r, session, conversation, body, p.Node, targetMoved, newConversation && !moved, p.Self, p.SelfOK, fromName, fromPace, summary, direct, p.Provider)
		return
	}

	// A new session may be placed on the entry node itself: the hub's pool
	// includes its source. The node then serves it locally instead of the hub
	// relaying it back. A moved request never reaches this block; placeMoved
	// skips the source there.
	p, ok := h.bestNodePlacementExcept(r.Context(), "", session, conversation, strategy)
	if !ok {
		refuseUnavailable(w, p)
		return
	}
	if source != "" && p.Node == source {
		// A maybe-recorded conversation may stay raw only on the account that
		// may already have it. When the source is some other account, do not
		// ask it to serve locally: redraw without it (the recorded account may
		// still be selected) or refuse below.
		if p.Entry.serveLocal && !(maybe != "" && !h.sameAccount(maybe, p.Account)) {
			h.grantPlacementLocal(w, r, session, conversation, affinityKey, sourceAccount, p)
			return
		}
		// An older source does not understand the serve-local signal; keep it
		// out of the draw, as before, so a rolling upgrade stays compatible.
		// The same redraw applies when the source may not have this
		// conversation and another account already may.
		p, ok = h.bestNodePlacementExcept(r.Context(), source, session, conversation, strategy)
		if !ok {
			// The source is usable but may not have this conversation, and no
			// other account can serve it. A headroom 429 would be false here
			// (the source has headroom) and the entry passes a Pool-Full 429
			// through instead of retrying another hub, so refuse as not-served.
			if maybe != "" && !h.sameAccount(maybe, source) {
				w.Header().Set(edge.HeaderNotServed, "1")
				http.Error(w, "the conversation may be served by another account", http.StatusServiceUnavailable)
				return
			}
			refuseUnavailable(w, p)
			return
		}
	}
	fromName, fromPace := h.oldSide("", false, -1, p)
	firstMoved := moved || (maybe != "" && !h.sameAccount(maybe, p.Account))
	h.serveTarget(w, r, session, conversation, body, p.Node, firstMoved, true, p.Self, p.SelfOK, fromName, fromPace, h.placementSummaryFor(placementKindFirst, p, ""), false, p.Provider)
}

func (h *Hub) grantPlacementLocal(w http.ResponseWriter, r *http.Request, session, conversation, placementKey, fingerprint string, p placement) {
	if _, ok := h.reservePlacement(w, r.Context(), session, conversation, p.Node, p.Provider, fingerprint, false, false); !ok {
		return
	}
	h.remember(placementKey, storedAffinity(p.Account, h.SelfID()))
	name := p.accountDisplay(h.SelfID())
	reason := "source node; serving locally"
	extra := ""
	if p.Provider != "" || p.Rule == placementRuleOpenDesign || p.Strategy != edge.ModelStrategyDefault {
		reason += fmt.Sprintf("; rule=%s branch=%s provider=%s hint=%s", p.Rule, p.Branch, p.Provider, p.Provider)
		if p.Rule == placementRuleOpenDesign {
			reason += fmt.Sprintf(" share=%d%% window=%s", openDesignSharePct(p.OpenDesignShare), p.Window)
		}
		if p.Provider != "" {
			extra = fmt.Sprintf(" provider=%s hint=%s", p.Provider, p.Provider)
		}
		if p.Rule != "" {
			extra += fmt.Sprintf(" rule=%s branch=%s", p.Rule, p.Branch)
		}
		if p.Rule == placementRuleOpenDesign {
			extra += fmt.Sprintf(" share=%d%% window=%s", openDesignSharePct(p.OpenDesignShare), p.Window)
		}
	}
	log.Printf("hub: place selected %s %s%s %s reason=%s",
		name, placementMetricsLog(p.Entry, p.Pace, p.UsageUnknown), extra,
		sessionFields(session, conversation), reason)
	w.Header().Set(edge.HeaderServeLocal, "1")
	if p.Provider != "" {
		w.Header().Set(edge.HeaderProviderHint, p.Provider)
	} else {
		w.Header().Del(edge.HeaderProviderHint)
	}
	attachPlacement(w, r, h.placementSummaryFor(placementKindLocal, p, reason))
	w.WriteHeader(http.StatusConflict)
}

// placeMoved places an existing session that must leave its previous account.
// The prefix is summarized first; a rate-limit switch between OpenCode and
// another provider is forwarded as it stands instead. If that is impossible the
// request is refused. oldKnown is false when the previous serving account is not
// known. allowance reports that the move is forced by a rate or allowance
// signal. exclude names accounts that must not be drawn (an account that just
// failed to serve).
func (h *Hub) placeMoved(w http.ResponseWriter, r *http.Request, session, conversation string, body []byte, source, old string, oldKnown bool, oldPace float64, allowance bool, exclude ...string) {
	h.placeMovedFor(w, r, session, conversation, body, source, old, oldKnown, oldPace, allowance, edge.ModelStrategyDefault, exclude...)
}

// placeMovedFor is placeMoved with the current request's explicit placement
// strategy, so a re-placement or failover caused by this request is placed by
// its top-level model rather than the default time share.
func (h *Hub) placeMovedFor(w http.ResponseWriter, r *http.Request, session, conversation string, body []byte, source, old string, oldKnown bool, oldPace float64, allowance bool, strategy edge.ModelStrategy, exclude ...string) {
	if r.Context().Err() != nil {
		// The caller is gone; do not record a move it did not ask for.
		return
	}
	p, ok := h.selectNodeFor(r.Context(), source, session, conversation, strategy, exclude...)
	if !ok {
		refuseUnavailable(w, p)
		return
	}
	if r.Context().Err() != nil {
		// The caller left during selection: no account will serve, so do not
		// log a move that did not happen.
		return
	}
	oldAccount := old
	if !oldKnown {
		oldAccount = ""
	} else if oldAccount == "" {
		// Home naming this hub with no affinity record means the hub itself
		// served: its own key is the OpenCode Go account.
		oldAccount = h.SelfID()
	}
	direct := allowance && crossesOpencodeSwitch(oldAccount, p.Account)
	moveReason := "serving account moved"
	if direct {
		moveReason = "rate-limit switch"
	}
	oldName, oldPace, summary := h.logNodeMove(session, conversation, old, oldKnown, oldPace, p, moveReason)
	h.serveTarget(w, r, session, conversation, body, p.Node, true, false, p.Self, p.SelfOK, oldName, oldPace, summary, direct, p.Provider)
}

// serveTarget sends to the chosen account. If that peer fails, an existing
// session is moved (compressed) and a first placement may be served by the
// hub's own key without compaction; neither case may forward the raw prefix to
// a different account. A direct rate-limit switch between OpenCode and another
// provider is the exception: it forwards the conversation as it stands.
// self is this hub's status already read for the placement, when the caller has
// it; from and fromPace are the old account of the move this placement replaces,
// for the refusal outcome line.
func (h *Hub) serveTarget(w http.ResponseWriter, r *http.Request, session, conversation string, body []byte, target string, moved, first bool, self statusEntry, selfOK bool, from string, fromPace float64, summary *placementSummary, direct bool, provider ...string) {
	if r.Context().Err() != nil {
		// The caller is gone; a placement now would only record a move.
		return
	}
	targetProvider := ""
	if len(provider) > 0 {
		targetProvider = provider[0]
	}
	placement := placementKey(session, conversation, edge.Subagent(r.Header))
	accountStored := target
	if targetProvider != "" {
		node := target
		if node == "" {
			node = h.SelfID()
		}
		accountStored = node + "/" + targetProvider
	}
	if target == "" {
		served, why := h.serveHere(w, r, session, conversation, body, moved && !direct, summary, direct, targetProvider)
		if served {
			// Mark only once this account has actually served the request. A
			// refused placement leaves the old affinity intact.
			if moved && !direct && from != h.SelfID() {
				h.markMoved(session, conversation)
			}
			h.remember(placement, accountStored)
			return
		}
		// Nothing was served: do not record the failed account as the
		// session's serving account. A moved request also completes its move
		// line here; a first placement has no move line to complete unless its
		// own egress failed, which the operator needs to see.
		if moved {
			log.Printf("hub: place %s not served %s from=%s old_pace=%s reason=%s",
				sessionFields(session, conversation), h.SelfID(), from, paceValue(fromPace), why)
		} else if why == "egress failed" {
			log.Printf("hub: place %s not served %s reason=%s",
				sessionFields(session, conversation), h.SelfID(), why)
		}
		return
	}
	h.mu.Lock()
	l := h.links[target]
	h.mu.Unlock()
	hubPeer := l != nil && l.kind == config.KindHub
	handled, sent, reason := h.servePeer(w, r, session, conversation, body, target, moved && !direct, hubPeer, summary, direct, targetProvider)
	if handled {
		if sent {
			// The peer wrote a response, so it is the account that served.
			// Mark the move before the request ends: bytes may have reached the
			// peer even if its response later fails.
			if moved && !direct {
				h.markMoved(session, conversation)
			}
			h.remember(placement, accountStored)
		} else {
			// prepare refused (503); nothing was sent and no account saw the
			// body. Do not record the peer as the serving account. target_pace
			// is the chosen account's own pace: it is not an old side, which
			// the move line before this one already named.
			log.Printf("hub: place %s not served %s target_pace=%s reason=%s",
				sessionFields(session, conversation), target, paceValue(h.cachedPace(target)), reason)
		}
		return
	}
	// The peer was in the pool a moment ago but did not serve. It may still
	// have received the request (a transport error or a rate limit), so a
	// moved conversation is marked before the fallback can refuse.
	if moved && !direct && sent {
		h.markMoved(session, conversation)
	}
	// Drop its cached status so a later placement does not pick it again.
	discardedPace := h.cachedPace(target)
	h.mu.Lock()
	delete(h.cached, target)
	h.mu.Unlock()

	if !selfOK {
		self, selfOK = h.entryOf(r.Context(), "")
	}
	// The fallback is a new placement served by this hub, not by the peer that
	// failed. Build its summary before serving so a refusal carries no summary.
	fallback := h.fallbackSummaryFor(target, discardedPace, summaryCandidates(summary), self, selfOK, reason)
	fallbackProvider := ""
	fallbackAccount := ""
	fallbackRule := ""
	fallbackBranch := ""
	var fallbackChosen hubAccount
	fallbackCanSelect := selfOK
	if !fallbackCanSelect && h.edge != nil && h.edge.HasProvidersList() {
		// A hub with provider accounts can still select one when its top-level
		// usage snapshot is unavailable; each provider carries its own state.
		self = statusEntry{
			key:        h.selfKeyID(),
			role:       config.KindHub,
			draining:   h.Draining(),
			serveLocal: true,
			providers:  providerEntriesFromStatuses(h.edge.ProviderStatuses()),
		}
		fallbackCanSelect = true
	}
	if fallbackCanSelect {
		strategy := edge.ModelStrategyFromBody(body)
		chosen, rule, branch, ok := h.selectFallbackAccountStrategy(self, h.now(), strategy)
		if !ok {
			w.Header().Set(edge.HeaderNotServed, "1")
			http.Error(w, "no usable account on this hub for fallback", http.StatusServiceUnavailable)
			log.Printf("hub: place %s not served %s from=%s old_pace=%s reason=unusable",
				sessionFields(session, conversation), h.SelfID(), target, paceValue(discardedPace))
			return
		}
		if strategy != edge.ModelStrategyDefault {
			// The fallback summary and log name the strategy that chose this
			// hub's own account.
			suffix := strategyReasonSuffix(strategy, branch)
			fallback.Reason += suffix
			fallback.MoveReason += suffix
			fallbackRule, fallbackBranch = rule, branch
		}
		fallbackChosen = chosen
		fallbackProvider = chosen.Provider
		if chosen.provider {
			fallbackAccount = storedAffinity(chosen.AccountID, h.SelfID())
			now := h.now()
			pace := accountPace(chosen, h.targetPct, now)
			fallback.New = chosen.AccountID
			fallback.Selected = placementNodeForAccount(chosen, pace, "")
			if pace >= 0 {
				fallback.NewPace = &pace
			} else {
				fallback.NewPace = nil
			}
			for i := range fallback.Candidates {
				if fallback.Candidates[i].ID == h.SelfID() {
					fallback.Candidates[i] = fallback.Selected
					break
				}
			}
		}
	}
	var served bool
	var why string
	// A fallback serves this hub's own key. If another account may already have
	// seen this conversation, the fallback must summarize even when the failed
	// target was the recorded account: only that same account may stay raw.
	maybe := h.maybeServed(session, conversation)
	summarize := !(first && !sent && !moved) || (maybe != "" && h.SelfID() != maybe)
	// A plan-spent 429 on the chosen account is a rate-limit switch. When it
	// crosses the OpenCode boundary, the fallback forwards the conversation as
	// it stands instead of summarizing it.
	fallbackDirect := false
	if reason == "peer rate limited" {
		newAccount := fallbackAccount
		if newAccount == "" {
			newAccount = h.SelfID()
		}
		fallbackDirect = crossesOpencodeSwitch(accountStored, newAccount)
	}
	if fallbackDirect {
		summarize = false
	}
	served, why = h.serveHere(w, r, session, conversation, body, summarize, fallback, fallbackDirect, fallbackProvider)
	// Log the fallback at its outcome: a 503 is not a completed transition.
	if !served {
		if why == "" {
			why = "fallback refused"
		} else if why == "prepare refused" {
			why = "fallback refused"
		}
		log.Printf("hub: place %s not served %s from=%s old_pace=%s reason=%s",
			sessionFields(session, conversation), h.SelfID(), target, paceValue(discardedPace), why)
		return
	}
	// Only a successful serve marks the move and records this hub as the
	// session's account. A refused fallback leaves both untouched.
	if summarize {
		h.markMoved(session, conversation)
	}
	h.remember(placement, fallbackAccount)
	fallbackDest := h.SelfID()
	if fallbackProvider != "" {
		fallbackDest = fallbackChosen.AccountID
	}
	strategySuffix := ""
	if fallbackRule != "" {
		strategySuffix = fmt.Sprintf(" rule=%s branch=%s", fallbackRule, fallbackBranch)
	}
	if selfOK || fallbackProvider != "" {
		st := self.s
		fallbackPace := health.Pace(st, h.targetPct, h.now())
		if fallbackProvider != "" {
			st = fallbackChosen.Status
			fallbackPace = accountPace(fallbackChosen, h.targetPct, h.now())
		}
		log.Printf("hub: place %s fallback %s -> %s old_pace=%s new_pace=%s month=%.0f%% reset=%s headroom=%.2f reason=%s%s",
			sessionFields(session, conversation), target, fallbackDest, paceValue(discardedPace),
			paceValue(fallbackPace), st.MonthlyPct*100,
			st.ResetAt.Format("2006-01-02"), st.Headroom, reason, strategySuffix)
	} else {
		log.Printf("hub: place %s fallback %s -> %s old_pace=%s new_pace=unknown reason=%s%s",
			sessionFields(session, conversation), target, fallbackDest, paceValue(discardedPace), reason, strategySuffix)
	}
}

func summaryCandidates(s *placementSummary) []placementNode {
	if s == nil {
		return nil
	}
	return s.Candidates
}

// serveWriter sets the placement header at WriteHeader, but only when the edge
// did not mark the response as a local egress failure: a failed account must
// never carry a placement claim naming it.
type serveWriter struct {
	http.ResponseWriter
	placement string
	failed    bool
	wrote     bool
}

func (w *serveWriter) WriteHeader(code int) {
	if w.wrote {
		return
	}
	w.wrote = true
	if code == http.StatusServiceUnavailable && w.Header().Get(edge.HeaderEgressFailed) == "1" {
		w.failed = true
	}
	if !w.failed && w.placement != "" {
		w.Header().Set(edge.HeaderPlacement, w.placement)
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *serveWriter) Write(p []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (w *serveWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		if !w.wrote {
			w.WriteHeader(http.StatusOK)
		}
		f.Flush()
	}
}

// serveHere prepares the body and serves it with this hub's own key. reason is
// empty on success; otherwise it says why no account was served, so a caller
// can log the real cause. The placement header is set by the writer wrapper
// after the edge strips the internal headers from the response it writes, and
// is withheld when the edge reports a local egress failure.
func (h *Hub) serveHere(w http.ResponseWriter, r *http.Request, session, conversation string, body []byte, moved bool, summary *placementSummary, direct bool, provider ...string) (served bool, reason string) {
	prov := ""
	if len(provider) > 0 {
		prov = provider[0]
	}
	next, ok := h.prepare(w, r, session, conversation, body, moved)
	if !ok {
		return false, "prepare refused"
	}
	undo, allowed := h.reservePlacement(w, r.Context(), session, conversation, h.SelfID(), prov, h.edge.AccountFingerprint(), moved, direct)
	if !allowed {
		return false, "placement state refused"
	}
	clone := r.Clone(tunnel.WithRelayed(r.Context()))
	clone.Body = io.NopCloser(bytes.NewReader(next))
	clone.Header = r.Header.Clone()
	clone.Header.Del(edge.HeaderMoved)
	clone.Header.Del(edge.LegacyHeaderMoved)
	clone.Header.Del(edge.HeaderDirectSwitch)
	if prov != "" {
		clone.Header.Set(edge.HeaderProviderHint, prov)
	} else {
		clone.Header.Del(edge.HeaderProviderHint)
	}
	placement := ""
	if summary != nil && placementRequested(r) {
		placement = summary.encode()
	}
	sw := &serveWriter{ResponseWriter: w, placement: placement}
	h.edge.ServeHTTP(sw, clone)
	if sw.failed {
		undo()
		return false, "egress failed"
	}
	return true, ""
}

// serveDirect serves a request that arrived over a hub peer link with this
// hub's own key. It never routes and never compacts: the sender is terminal.
func (h *Hub) serveDirect(w http.ResponseWriter, r *http.Request, source string) {
	if from := r.Header.Get(edge.HeaderFrom); from != "" && from != source {
		log.Printf("hub: rejected hub egress from %q claiming %q", source, from)
		http.Error(w, "sender does not match the authenticated hub", http.StatusForbidden)
		return
	}
	if hop := r.Header.Get(edge.HeaderHop); hop != "" {
		n, err := strconv.Atoi(hop)
		if err != nil || n < 1 {
			http.Error(w, "bad hop", http.StatusBadRequest)
			return
		}
		if n >= 2 {
			http.Error(w, "hub hop limit reached", http.StatusLoopDetected)
			return
		}
	}
	undo := func() {}
	if h.PlacementJournal != nil && r.URL.Path != "/healthz" {
		session := r.Header.Get(h.edge.SessionHeader())
		conversation := edge.Conversation(r.Header, h.edge.SessionHeader())
		if session == "" {
			session = conversation
		}
		if session == "" {
			refuseMoved(w, "hub placement requires a session or conversation identity")
			return
		}
		// The sending hub owns the placement decision. The terminal envelope
		// cannot prove that a later raw request is safe on this account.
		var ok bool
		undo, ok = h.reservePlacement(w, r.Context(), session, conversation, "", "", "", true, false)
		if !ok {
			return
		}
	}
	clone := r.Clone(tunnel.WithRelayed(r.Context()))
	clone.Header = r.Header.Clone()
	clone.Header.Del(edge.HeaderMoved)
	clone.Header.Del(edge.LegacyHeaderMoved)
	clone.Header.Del(edge.HeaderDirectSwitch)
	if h.PlacementJournal == nil {
		h.edge.ServeHTTP(w, clone)
		return
	}
	sw := &serveWriter{ResponseWriter: w}
	h.edge.ServeHTTP(sw, clone)
	if sw.failed {
		undo()
	}
}

// servePeer hands the request to another node or peer hub. A moved request is
// summarized so the peer never receives the original prefix; a first placement
// is not. handled reports that a response was written; sent reports that the
// request may have reached the peer (so its account may have seen the prefix).
// reason says why the peer did not serve, for a caller's fallback line.
func (h *Hub) servePeer(w http.ResponseWriter, r *http.Request, session, conversation string, body []byte, id string, moved, hubPeer bool, summary *placementSummary, direct bool, provider ...string) (handled, sent bool, reason string) {
	prov := ""
	if len(provider) > 0 {
		prov = provider[0]
	}
	if r.Context().Err() != nil {
		// The caller is gone before this peer was tried. Keep the account the
		// session already had instead of recording a failure it did not see.
		return true, true, ""
	}
	h.mu.Lock()
	l := h.links[id]
	h.mu.Unlock()
	if l == nil {
		return false, false, "peer link gone"
	}
	h.edge.ApplyClientIdentity(r.Header)

	next, ok := h.prepare(w, r, session, conversation, body, moved)
	if !ok {
		return true, false, "peer refused preparation"
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+id+r.URL.RequestURI(), bytes.NewReader(next))
	if err != nil {
		return false, false, "peer unreachable"
	}
	copyHeader(req.Header, r.Header)
	req.Header.Del(edge.HeaderMoved)
	req.Header.Del(edge.LegacyHeaderMoved)
	req.Header.Del(edge.HeaderDirectSwitch)
	if prov != "" {
		req.Header.Set(edge.HeaderProviderHint, prov)
	} else {
		req.Header.Del(edge.HeaderProviderHint)
	}
	if hubPeer {
		// A hub peer is terminal: it serves with its own key and never routes.
		req.Header.Set(edge.HeaderHop, "1")
		req.Header.Set(edge.HeaderFrom, h.SelfID())
	} else {
		// The new peer reads the tunnel mark; the legacy header keeps an old
		// peer from trying to move the request again.
		req.Header.Set(edge.LegacyHeaderForwarded, "1")
	}
	edge.StripHopByHop(req.Header)

	undo, ok := h.reservePlacement(w, r.Context(), session, conversation, id, prov, l.accountFP, moved, direct)
	if !ok {
		return true, false, "placement state refused"
	}
	resp, err := l.tr.RoundTrip(req)
	if err != nil {
		if r.Context().Err() != nil {
			// The caller canceled while this peer had the request. That is not
			// proof the peer failed: keep its cached status and the session's
			// affinity, and let the next turn continue there.
			log.Printf("hub: %s %s %q attempt abandoned by caller: %v", sessionFields(session, conversation), l.kind, id, err)
			return true, true, ""
		}
		log.Printf("hub: %s %s %q unreachable: %v", sessionFields(session, conversation), l.kind, id, err)
		return false, true, "peer unreachable"
	}
	// A marked 503 says the peer never reached its upstream or never routed the
	// request. It is not a served response: close it and let serveTarget run its
	// normal fallback (self for a first placement, summarize-then-self for a
	// move) instead of handing the client the peer's failure.
	if resp.StatusCode == http.StatusServiceUnavailable &&
		(resp.Header.Get(edge.HeaderEgressFailed) == "1" || resp.Header.Get(edge.HeaderNotServed) == "1") {
		_ = resp.Body.Close()
		if resp.Header.Get(edge.HeaderNotServed) == "1" {
			undo()
		}
		why := "egress failed"
		if resp.Header.Get(edge.HeaderEgressFailed) != "1" {
			why = "peer not served"
		}
		log.Printf("hub: %s %s %q did not serve: %s", sessionFields(session, conversation), l.kind, id, why)
		// A local egress failure can occur after the upstream received bytes.
		return false, h.PlacementJournal != nil && resp.Header.Get(edge.HeaderNotServed) != "1", why
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		peek, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		if edge.ShortTermLimit(peek) {
			// A burst limiter clears by waiting; passing it through avoids
			// duplicating the request on another account. Reassemble the full
			// body so a body over 8 KiB is not truncated.
			orig := resp.Body
			resp.Body = multiReadCloser{Reader: io.MultiReader(bytes.NewReader(peek), orig), closer: orig}
			log.Printf("hub: %s %s %q hit a burst limit; passing it through", sessionFields(session, conversation), l.kind, id)
			// The peer really wrote this response, so the placement it was
			// chosen by is the one the caller reads.
			attachPlacement(w, r, summary)
			writeResponse(w, resp)
			return true, true, ""
		}
		_ = resp.Body.Close()
		log.Printf("hub: %s %s %q is rate limited", sessionFields(session, conversation), l.kind, id)
		return false, true, "peer rate limited"
	}
	log.Printf("hub: %s relayed to %s %q -> %d", sessionFields(session, conversation), l.kind, id, resp.StatusCode)
	attachPlacement(w, r, summary)
	writeResponse(w, resp)
	return true, true, ""
}

// acceptEpoch records a node's owner-change counter. Within one boot a lower
// counter is stale; a different boot is a restarted node and resets the record.
// A non-empty header that does not parse is malformed.
func (h *Hub) acceptEpoch(session, header string) (ok bool, malformed bool, bootChanged bool) {
	if header == "" {
		return true, false, false // legacy node
	}
	boot, epoch, parsed := parseEpoch(header)
	if !parsed {
		return false, true, false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, known := h.epochs[session]
	if known && rec.boot == boot && epoch < rec.epoch {
		return false, false, false
	}
	bootChanged = known && rec.boot != boot
	if !known {
		// sessions are client-supplied, so bound the table the same way the
		// affinity table is bounded; otherwise the map grows for the life of
		// the process.
		h.epochOrder = append(h.epochOrder, session)
		if len(h.epochOrder) > affinityCap {
			oldest := h.epochOrder[0]
			h.epochOrder = h.epochOrder[1:]
			delete(h.epochs, oldest)
		}
	}
	h.epochs[session] = epochRecord{boot: boot, epoch: epoch}
	return true, false, bootChanged
}

func parseEpoch(v string) (boot string, epoch uint64, ok bool) {
	i := strings.LastIndex(v, "-")
	if i <= 0 || i == len(v)-1 {
		return "", 0, false
	}
	n, err := strconv.ParseUint(v[i+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return v[:i], n, true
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
