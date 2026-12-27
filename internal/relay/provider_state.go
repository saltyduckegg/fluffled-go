package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sort"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/status"
)

// openDesignAccountState is one OpenDesign provider account's shared block and
// probe state. It is replicated between hubs with a monotonic revision; it
// never contains provider keys or request payloads.
type openDesignAccountState struct {
	Account          string    `json:"account"`
	Blocked          bool      `json:"blocked"`
	BlockedUntil     time.Time `json:"blockedUntil,omitempty"`
	NextProbeAt      time.Time `json:"nextProbeAt,omitempty"`
	LastProbeResult  string    `json:"lastProbeResult,omitempty"`
	LastProbeError   string    `json:"lastProbeError,omitempty"`
	LastProbeAt      time.Time `json:"lastProbeAt,omitempty"`
	ProbeAttempts    int       `json:"probeAttempts"`
	RecoveredAt      time.Time `json:"recoveredAt,omitempty"`
	LastBlockedAt    time.Time `json:"lastBlockedAt,omitempty"`
	Revision         uint64    `json:"revision"`
	UpdatedAt        time.Time `json:"updatedAt,omitempty"`
	ProbeClaimedBy   string    `json:"probeClaimedBy,omitempty"`
	ProbeClaimUntil  time.Time `json:"probeClaimUntil,omitempty"`
	ProbeClaimWindow time.Time `json:"probeClaimWindow,omitempty"`
}

type providerStateEnvelope struct {
	States []openDesignAccountState `json:"states"`
}

func (h *Hub) now() time.Time {
	if h != nil && h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func (h *Hub) openDesignBlockDurationValue() time.Duration {
	if h != nil && h.OpenDesignBlock > 0 {
		return h.OpenDesignBlock
	}
	return 5 * time.Hour
}

func (h *Hub) probeTimeoutValue() time.Duration {
	if h != nil && h.ProbeTimeout > 0 {
		return h.ProbeTimeout
	}
	return 12 * time.Second
}

func (h *Hub) probeClaimLeaseValue() time.Duration {
	if h != nil && h.ProbeClaimLease > 0 {
		return h.ProbeClaimLease
	}
	lease := 30 * time.Second
	if need := h.probeTimeoutValue() + 5*time.Second; need > lease {
		lease = need
	}
	return lease
}

func (h *Hub) probePriorityGraceValue() time.Duration {
	return 5 * time.Second
}

// providerControlTickTimeout keeps the scheduler's per-tick budget at least the
// fixed base, but never below the configured probe timeout plus margin, so a
// longer configured probe is not cancelled by the control loop. The claim lease
// uses the same probe timeout plus margin so it cannot expire during a probe.
func (h *Hub) providerControlTickTimeout() time.Duration {
	timeout := 20 * time.Second
	if need := h.probeTimeoutValue() + 5*time.Second; need > timeout {
		timeout = need
	}
	return timeout
}

// dueProbeCount returns how many OpenDesign accounts are due for a probe, at
// least one. ProviderTick runs them sequentially under one tick context, so
// the tick budget must cover every probe it may run.
func (h *Hub) dueProbeCount(now time.Time) int {
	h.providerMu.Lock()
	defer h.providerMu.Unlock()
	n := 0
	for account, st := range h.odStates {
		if st == nil || !st.Blocked || st.NextProbeAt.IsZero() || now.Before(st.NextProbeAt) {
			continue
		}
		if _, provider := splitAccountID(account); provider == openDesignProviderName {
			n++
		}
	}
	if n < 1 {
		return 1
	}
	return n
}

// openDesignAccountBlock returns the shared block state for exactly one
// canonical OpenDesign account. A block on another node's OpenDesign account
// never makes this account unavailable.
func (h *Hub) openDesignAccountBlock(account string) (bool, time.Time) {
	_, _, _, canonical := h.parseAccountID(account)
	h.providerMu.Lock()
	defer h.providerMu.Unlock()
	st := h.odStates[canonical]
	if st == nil || !st.Blocked {
		return false, time.Time{}
	}
	return true, st.BlockedUntil
}

func (h *Hub) stateByAccountLocked(account string) *openDesignAccountState {
	if h.odStates == nil {
		h.odStates = map[string]*openDesignAccountState{}
	}
	st := h.odStates[account]
	if st == nil {
		st = &openDesignAccountState{Account: account}
		h.odStates[account] = st
	}
	return st
}

// RecordOpenDesignBlock records a window-exhaustion block for one account at
// detectedAt using the configured default interval (five hours by default).
// The change is broadcast promptly to peer hubs.
func (h *Hub) RecordOpenDesignBlock(account string, detectedAt time.Time) {
	if h == nil || account == "" {
		return
	}
	if detectedAt.IsZero() {
		detectedAt = h.now()
	}
	h.RecordOpenDesignBlockUntil(account, detectedAt, detectedAt.Add(h.openDesignBlockDurationValue()))
}

// RecordOpenDesignBlockUntil records a window-exhaustion block for one account
// with the effective upstream-derived deadline (Retry-After/retryAt) or the
// configured default when blockedUntil is missing. The change is broadcast
// promptly to peer hubs; an active block only extends and a delayed older event
// never shortens it.
func (h *Hub) RecordOpenDesignBlockUntil(account string, detectedAt, blockedUntil time.Time) {
	if h == nil || account == "" {
		return
	}
	if detectedAt.IsZero() {
		detectedAt = h.now()
	}
	if blockedUntil.IsZero() || !blockedUntil.After(detectedAt) {
		blockedUntil = detectedAt.Add(h.openDesignBlockDurationValue())
	}
	now := h.now()
	until := blockedUntil
	h.providerMu.Lock()
	st := h.stateByAccountLocked(account)
	if st.Blocked && !detectedAt.After(st.LastBlockedAt) {
		// A delayed event older than (or equal to) the event that started the
		// active block must not shorten its deadlines or regress its revision.
		last := st.LastBlockedAt
		blockedUntil := st.BlockedUntil
		next := st.NextProbeAt
		h.providerMu.Unlock()
		log.Printf("hub: open-design block event ignored account=%s detected_at=%s last_blocked_at=%s blocked_until=%s next_probe_at=%s",
			account, detectedAt.UTC().Format(time.RFC3339), last.UTC().Format(time.RFC3339),
			blockedUntil.UTC().Format(time.RFC3339), next.UTC().Format(time.RFC3339))
		return
	}
	if st.Blocked {
		// An active block only extends: a newer event keeps the later of the
		// current deadline and the new event's deadline, and a failed probe's
		// later NextProbeAt is never pulled back.
		if st.BlockedUntil.After(until) {
			until = st.BlockedUntil
		}
		if st.NextProbeAt.After(until) {
			until = st.NextProbeAt
		}
	}
	st.Revision++
	st.UpdatedAt = now
	st.Blocked = true
	st.BlockedUntil = until
	st.NextProbeAt = until
	st.LastBlockedAt = detectedAt
	st.ProbeClaimedBy = ""
	st.ProbeClaimUntil = time.Time{}
	st.ProbeClaimWindow = time.Time{}
	rev := st.Revision
	h.providerMu.Unlock()
	log.Printf("hub: open-design blocked account=%s detected_at=%s blocked_until=%s next_probe_at=%s revision=%d",
		account, detectedAt.UTC().Format(time.RFC3339), until.UTC().Format(time.RFC3339), until.UTC().Format(time.RFC3339), rev)
	h.broadcastProviderState()
}

// RecordOpenDesignBlockForNode records a block detected on a node or this hub.
func (h *Hub) RecordOpenDesignBlockForNode(nodeRaw, provider string, detectedAt time.Time) {
	node := nodeRaw
	if node == "" {
		node = h.SelfID()
	}
	h.RecordOpenDesignBlock(node+"/"+provider, detectedAt)
}

type probeOutcome struct {
	OK         bool
	Detail     string
	StatusCode int
}

// probeClaimCurrent reports whether a probe claim still belongs to the
// account's current block generation. A newer 429, peer state update or
// another claim advances the state, so an older probe result must not clear or
// reschedule the newer block.
func probeClaimCurrent(st *openDesignAccountState, claim openDesignAccountState) bool {
	return st != nil && st.Blocked && st.Revision == claim.Revision &&
		st.ProbeClaimedBy == claim.ProbeClaimedBy &&
		st.ProbeClaimWindow.Equal(claim.ProbeClaimWindow) &&
		st.NextProbeAt.Equal(claim.NextProbeAt) &&
		st.LastBlockedAt.Equal(claim.LastBlockedAt)
}

// applyProbeResult applies one completed probe result at completedAt. A result
// whose claim no longer matches the current block generation is discarded.
// Success clears the block and records recovery; any failure keeps the block
// and schedules the next probe one block interval after completion.
func (h *Hub) applyProbeResult(claim openDesignAccountState, res probeOutcome, completedAt time.Time) {
	account := claim.Account
	if completedAt.IsZero() {
		completedAt = h.now()
	}
	dur := h.openDesignBlockDurationValue()
	h.providerMu.Lock()
	st := h.stateByAccountLocked(account)
	if !probeClaimCurrent(st, claim) {
		rev := st.Revision
		blockedUntil := st.BlockedUntil
		next := st.NextProbeAt
		h.providerMu.Unlock()
		log.Printf("hub: open-design probe result=stale account=%s status=%d claimed_revision=%d revision=%d blocked_until=%s next_probe_at=%s",
			account, res.StatusCode, claim.Revision, rev,
			blockedUntil.UTC().Format(time.RFC3339), next.UTC().Format(time.RFC3339))
		return
	}
	st.Revision++
	st.UpdatedAt = h.now()
	st.LastProbeAt = completedAt
	st.ProbeAttempts++
	st.ProbeClaimedBy = ""
	st.ProbeClaimUntil = time.Time{}
	st.ProbeClaimWindow = time.Time{}
	if res.OK {
		st.Blocked = false
		st.BlockedUntil = time.Time{}
		st.NextProbeAt = time.Time{}
		st.LastProbeResult = "success"
		st.LastProbeError = ""
		st.RecoveredAt = completedAt
	} else {
		st.Blocked = true
		st.BlockedUntil = completedAt.Add(dur)
		st.NextProbeAt = completedAt.Add(dur)
		st.LastProbeResult = "failed"
		st.LastProbeError = res.Detail
	}
	rev := st.Revision
	attempts := st.ProbeAttempts
	next := st.NextProbeAt
	h.providerMu.Unlock()
	if res.OK {
		log.Printf("hub: open-design probe result=success account=%s status=%d attempts=%d revision=%d recovered_at=%s",
			account, res.StatusCode, attempts, rev, completedAt.UTC().Format(time.RFC3339))
	} else {
		log.Printf("hub: open-design probe result=failed account=%s detail=%s status=%d attempts=%d revision=%d next_probe_at=%s",
			account, res.Detail, res.StatusCode, attempts, rev, next.UTC().Format(time.RFC3339))
	}
	h.invalidateAccountStatusCache(account)
	h.broadcastProviderState()
}

// invalidateAccountStatusCache drops a node's cached status when its
// OpenDesign block state changes, so placement promptly uses fresh provider
// status (including after a successful probe recovery) instead of the 20-minute
// peer status cache.
func (h *Hub) invalidateAccountStatusCache(account string) {
	raw, _, _, _ := h.parseAccountID(account)
	if raw == "" {
		return
	}
	h.mu.Lock()
	delete(h.cached, raw)
	h.mu.Unlock()
}

func stateEventTime(st openDesignAccountState) time.Time {
	t := st.LastProbeAt
	if st.LastBlockedAt.After(t) {
		t = st.LastBlockedAt
	}
	if st.RecoveredAt.After(t) {
		t = st.RecoveredAt
	}
	return t
}

// openDesignStateEpoch is the causal block generation a snapshot describes. A
// block belongs to the 429 event that started it (LastBlockedAt); a recovery
// belongs to the block it ended, so a recovery captured during an older block
// cannot clear a newer active block even when the recovering hub gave it a
// higher local revision. Legacy recovery snapshots without LastBlockedAt use
// RecoveredAt so an unblocked state still supersedes an older block.
func openDesignStateEpoch(st openDesignAccountState) time.Time {
	if !st.LastBlockedAt.IsZero() {
		return st.LastBlockedAt
	}
	if !st.Blocked && !st.RecoveredAt.IsZero() {
		return st.RecoveredAt
	}
	return time.Time{}
}

// adoptOpenDesignState reports whether incoming is the newer snapshot. Block
// generation order decides across hubs before each hub's local revision, so
// partitions converge regardless of how many local updates each side made.
// Within one generation the highest revision, then the latest observation time
// and a deterministic tie-break win.
func adoptOpenDesignState(local, incoming openDesignAccountState) bool {
	if incoming.Account != local.Account {
		return false
	}
	le, ie := openDesignStateEpoch(local), openDesignStateEpoch(incoming)
	if !ie.Equal(le) {
		return ie.After(le)
	}
	if !le.IsZero() && incoming.Blocked != local.Blocked {
		// The same known block generation: a recovery supersedes the active
		// block, while a block snapshot from that generation cannot resurrect a
		// block that already recovered.
		return !incoming.Blocked
	}
	if incoming.Revision != local.Revision {
		return incoming.Revision > local.Revision
	}
	if !incoming.UpdatedAt.Equal(local.UpdatedAt) {
		return incoming.UpdatedAt.After(local.UpdatedAt)
	}
	ie, le = stateEventTime(incoming), stateEventTime(local)
	if !ie.Equal(le) {
		return ie.After(le)
	}
	if !incoming.NextProbeAt.Equal(local.NextProbeAt) {
		return incoming.NextProbeAt.After(local.NextProbeAt)
	}
	if incoming.Blocked != local.Blocked {
		return incoming.Blocked
	}
	ij, _ := json.Marshal(incoming)
	lj, _ := json.Marshal(local)
	return bytes.Compare(ij, lj) > 0
}

// mergeOpenDesignState picks the newer snapshot by block generation first and
// local revision within that generation. The result is deterministic and
// symmetric so hubs converge on one state regardless of which side merges
// first. Active block deadlines never shorten, a stale recovery whose
// LastBlockedAt predates the active block is rejected, and revision/UpdatedAt
// advance to the highest seen so the merged state is stable when synced back.
func mergeOpenDesignState(local, incoming openDesignAccountState) (openDesignAccountState, bool) {
	if incoming.Account != local.Account {
		return local, false
	}
	merged := local
	if adoptOpenDesignState(local, incoming) {
		merged = incoming
	}
	if local.Revision > merged.Revision {
		merged.Revision = local.Revision
	}
	if incoming.Revision > merged.Revision {
		merged.Revision = incoming.Revision
	}
	if local.UpdatedAt.After(merged.UpdatedAt) {
		merged.UpdatedAt = local.UpdatedAt
	}
	if incoming.UpdatedAt.After(merged.UpdatedAt) {
		merged.UpdatedAt = incoming.UpdatedAt
	}
	if local.Blocked && incoming.Blocked {
		if local.BlockedUntil.After(merged.BlockedUntil) {
			merged.BlockedUntil = local.BlockedUntil
		}
		if incoming.BlockedUntil.After(merged.BlockedUntil) {
			merged.BlockedUntil = incoming.BlockedUntil
		}
		if local.NextProbeAt.After(merged.NextProbeAt) {
			merged.NextProbeAt = local.NextProbeAt
		}
		if incoming.NextProbeAt.After(merged.NextProbeAt) {
			merged.NextProbeAt = incoming.NextProbeAt
		}
		if local.LastBlockedAt.After(merged.LastBlockedAt) {
			merged.LastBlockedAt = local.LastBlockedAt
		}
		if incoming.LastBlockedAt.After(merged.LastBlockedAt) {
			merged.LastBlockedAt = incoming.LastBlockedAt
		}
	}
	return merged, merged != local
}

func sortOpenDesignStates(states []openDesignAccountState) {
	sort.Slice(states, func(i, j int) bool { return states[i].Account < states[j].Account })
}

func (h *Hub) ProviderStateSnapshot() []openDesignAccountState {
	states := make([]openDesignAccountState, 0)
	h.providerMu.Lock()
	for _, st := range h.odStates {
		states = append(states, *st)
	}
	h.providerMu.Unlock()
	sortOpenDesignStates(states)
	return states
}

func (h *Hub) mergeProviderStates(incoming []openDesignAccountState) []openDesignAccountState {
	changed := map[string]bool{}
	h.providerMu.Lock()
	for _, in := range incoming {
		if in.Account == "" {
			continue
		}
		cur := h.stateByAccountLocked(in.Account)
		merged, adopt := mergeOpenDesignState(*cur, in)
		if adopt {
			*cur = merged
			changed[in.Account] = true
		}
	}
	out := make([]openDesignAccountState, 0, len(h.odStates))
	for _, st := range h.odStates {
		out = append(out, *st)
	}
	h.providerMu.Unlock()
	for account := range changed {
		h.invalidateAccountStatusCache(account)
	}
	sortOpenDesignStates(out)
	return out
}

func (h *Hub) providerEnvelope() providerStateEnvelope {
	return providerStateEnvelope{States: h.ProviderStateSnapshot()}
}

func (h *Hub) peerLinksForState() map[string]http.RoundTripper {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := map[string]http.RoundTripper{}
	for id, l := range h.links {
		if l != nil && l.kind == "hub" && l.tr != nil {
			out[id] = l.tr
		}
	}
	return out
}

func (h *Hub) syncWarnedPeer(peerID string) bool {
	h.providerMu.Lock()
	defer h.providerMu.Unlock()
	return h.syncWarned[peerID]
}

func (h *Hub) clearSyncWarning(peerID string) {
	h.providerMu.Lock()
	delete(h.syncWarned, peerID)
	h.providerMu.Unlock()
}

func (h *Hub) broadcastProviderState() {
	env := h.providerEnvelope()
	if len(env.States) == 0 {
		return
	}
	for id, tr := range h.peerLinksForState() {
		if h.syncWarnedPeer(id) {
			continue
		}
		h.sendProviderState(id, tr, env)
	}
}

func (h *Hub) sendProviderState(peerID string, tr http.RoundTripper, env providerStateEnvelope) {
	body, err := json.Marshal(env)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+peerID+"/status?provider_state=1", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := tr.RoundTrip(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}
	var reply providerStateEnvelope
	if err := json.NewDecoder(io.LimitReader(resp.Body, 256<<10)).Decode(&reply); err != nil {
		return
	}
	if len(reply.States) == 0 {
		if len(env.States) == 0 {
			return
		}
		// An older peer answers /status with its normal status body and no
		// state envelope. Degrade to local state and stop pushing until the
		// peer reconnects, so there is no retry loop.
		h.providerMu.Lock()
		if h.syncWarned == nil {
			h.syncWarned = map[string]bool{}
		}
		first := !h.syncWarned[peerID]
		h.syncWarned[peerID] = true
		h.providerMu.Unlock()
		if first {
			log.Printf("hub: provider state sync peer=%s unsupported by legacy peer; keeping local state", peerID)
		}
		return
	}
	h.mergeProviderStates(reply.States)
}

// SyncProviderState pushes this hub's state to every connected peer hub and
// merges what each peer knows, recovering a missed update.
func (h *Hub) SyncProviderState(ctx context.Context) {
	env := h.providerEnvelope()
	if len(env.States) == 0 {
		return
	}
	for id, tr := range h.peerLinksForState() {
		if ctx.Err() != nil {
			return
		}
		if h.syncWarnedPeer(id) {
			continue
		}
		h.sendProviderState(id, tr, env)
	}
}

func (h *Hub) syncProviderStateWith(peerID string) {
	h.mu.Lock()
	l := h.links[peerID]
	h.mu.Unlock()
	if l == nil || l.kind != "hub" || l.tr == nil {
		return
	}
	h.clearSyncWarning(peerID)
	env := h.providerEnvelope()
	if len(env.States) == 0 {
		// Still ask the peer: it may hold state we lost on restart.
		env = providerStateEnvelope{States: []openDesignAccountState{}}
	}
	h.sendProviderState(peerID, l.tr, env)
}

// handleProviderStateSync merges a peer hub's state snapshot and answers with
// the merged local snapshot.
func (h *Hub) handleProviderStateSync(w http.ResponseWriter, r *http.Request, source string) {
	var env providerStateEnvelope
	if err := json.NewDecoder(io.LimitReader(r.Body, 256<<10)).Decode(&env); err != nil {
		http.Error(w, "bad provider state", http.StatusBadRequest)
		return
	}
	merged := h.mergeProviderStates(env.States)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(providerStateEnvelope{States: merged})
}

type providerEvent struct {
	Provider     string     `json:"provider"`
	DetectedAt   time.Time  `json:"detectedAt"`
	BlockedUntil *time.Time `json:"blockedUntil,omitempty"`
}

// handleProviderEvent receives a prompt window-exhaustion report from a node
// over its tunnel. The optional blockedUntil is the effective deadline derived
// from upstream Retry-After/retryAt; an older node omits it and the configured
// default interval applies.
func (h *Hub) handleProviderEvent(w http.ResponseWriter, r *http.Request, source string) {
	var ev providerEvent
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&ev); err != nil {
		http.Error(w, "bad provider event", http.StatusBadRequest)
		return
	}
	if ev.Provider != openDesignProviderName {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":false,"ignored":true}`)
		return
	}
	at := ev.DetectedAt
	if at.IsZero() {
		at = h.now()
	}
	// The account belongs to the authenticated node source, not a claimed id.
	account := source + "/" + ev.Provider
	h.mu.Lock()
	delete(h.cached, source)
	h.mu.Unlock()
	if ev.BlockedUntil != nil && !ev.BlockedUntil.IsZero() {
		h.RecordOpenDesignBlockUntil(account, at, *ev.BlockedUntil)
	} else {
		h.RecordOpenDesignBlock(account, at)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"ok":true,"event":true}`)
}

type providerProbeRequest struct {
	Provider string `json:"provider"`
}

type providerProbeReply struct {
	Probe      bool      `json:"probe"`
	Provider   string    `json:"provider,omitempty"`
	OK         bool      `json:"ok"`
	StatusCode int       `json:"statusCode,omitempty"`
	Error      string    `json:"error,omitempty"`
	At         time.Time `json:"at,omitempty"`
}

// handleProviderProbe serves a peer hub's probe control request for a provider
// account hosted on this hub. It runs this hub's own edge probe for the named
// provider and answers with the same reply shape as the node probe endpoint.
// Only the provider name crosses the tunnel; keys stay on this hub.
func (h *Hub) handleProviderProbe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "probe control requires POST", http.StatusMethodNotAllowed)
		return
	}
	var req providerProbeRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil {
		http.Error(w, "bad probe control request", http.StatusBadRequest)
		return
	}
	reply := providerProbeReply{Probe: true, Provider: req.Provider}
	if h.edge == nil {
		reply.Error = "no_edge"
	} else {
		res := h.edge.ProbeProvider(r.Context(), req.Provider)
		reply.Provider = res.Provider
		reply.OK = res.OK
		reply.StatusCode = res.StatusCode
		reply.Error = res.Error
		reply.At = res.At
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(reply)
}

func (h *Hub) hasSmallerProbePeer() bool {
	self := h.SelfID()
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, l := range h.links {
		if id == self || l == nil || l.kind != "hub" || l.tr == nil {
			continue
		}
		if id < self {
			return true
		}
	}
	return false
}

// claimProbe tries to take the shared probe claim for one due account. The
// claim and its lease are replicated to peer hubs so at most one hub sends a
// probe per window while they can communicate. When a connected peer with a
// smaller id exists, this hub gives it a short priority grace period to claim
// first; when hubs are partitioned the remaining hub claims its own view.
func (h *Hub) claimProbe(account string, now time.Time) (openDesignAccountState, bool) {
	h.providerMu.Lock()
	defer h.providerMu.Unlock()
	st := h.odStates[account]
	if st == nil || !st.Blocked || st.NextProbeAt.IsZero() || now.Before(st.NextProbeAt) {
		return openDesignAccountState{}, false
	}
	if st.ProbeClaimedBy != "" && now.Before(st.ProbeClaimUntil) && st.ProbeClaimWindow.Equal(st.NextProbeAt) {
		return openDesignAccountState{}, false
	}
	if h.hasSmallerProbePeer() && now.Before(st.NextProbeAt.Add(h.probePriorityGraceValue())) {
		return openDesignAccountState{}, false
	}
	st.Revision++
	st.UpdatedAt = now
	st.ProbeClaimedBy = h.SelfID()
	st.ProbeClaimUntil = now.Add(h.probeClaimLeaseValue())
	st.ProbeClaimWindow = st.NextProbeAt
	return *st, true
}

// ProviderTick claims and runs due OpenDesign probes. It is called
// periodically by RunProviderControl and directly by deterministic tests.
func (h *Hub) ProviderTick(ctx context.Context) {
	states := h.ProviderStateSnapshot()
	for _, snap := range states {
		_, provider := splitAccountID(snap.Account)
		if provider != openDesignProviderName {
			continue
		}
		// Read the time per account: earlier sequential probes in this tick may
		// have taken up to their full timeout, and the claim lease for a later
		// probe must start when that probe is actually claimed.
		now := h.now()
		if !snap.Blocked || snap.NextProbeAt.IsZero() || now.Before(snap.NextProbeAt) {
			continue
		}
		if ctx.Err() != nil {
			// The scheduler is shutting down; do not claim another probe.
			return
		}
		claim, claimed := h.claimProbe(snap.Account, now)
		if !claimed {
			continue
		}
		log.Printf("hub: open-design probe claim account=%s hub=%s attempt=%d next_probe_at=%s",
			claim.Account, h.SelfID(), claim.ProbeAttempts+1, claim.NextProbeAt.UTC().Format(time.RFC3339))
		h.broadcastProviderState()
		res := h.runProbe(ctx, claim.Account)
		completed := h.now()
		h.applyProbeResult(claim, res, completed)
	}
}

// RunProviderControl runs the hub's probe scheduler and periodic anti-entropy
// state sync until ctx ends.
func (h *Hub) RunProviderControl(ctx context.Context) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	ticks := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			budget := h.providerControlTickTimeout() * time.Duration(h.dueProbeCount(h.now()))
			tickCtx, cancel := context.WithTimeout(ctx, budget)
			h.ProviderTick(tickCtx)
			ticks++
			if ticks%40 == 0 {
				h.SyncProviderState(tickCtx)
			}
			cancel()
		}
	}
}

// runProbe sends one probe control message to the OpenDesign host node over its
// tunnel, or probes this hub's own edge when the host is the hub itself.
func (h *Hub) runProbe(ctx context.Context, account string) probeOutcome {
	nodeDisplay, provider := splitAccountID(account)
	if provider != openDesignProviderName {
		return probeOutcome{Detail: "unsupported_provider"}
	}
	nodeRaw := nodeDisplay
	if nodeDisplay == h.SelfID() {
		nodeRaw = ""
	}
	// Each probe gets its own configured timeout, independent of how much of
	// the control tick earlier sequential probes used. The tick context's
	// deadline covers only waiting between probes; cancellation still stops
	// the scheduler from claiming the next account.
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), h.probeTimeoutValue())
	defer cancel()
	if nodeRaw == "" {
		if h.edge == nil {
			return probeOutcome{Detail: "no_edge"}
		}
		r := h.edge.ProbeProvider(pctx, provider)
		detail := r.Error
		if !r.OK && detail == "" {
			detail = "failed"
		}
		return probeOutcome{OK: r.OK, Detail: detail, StatusCode: r.StatusCode}
	}
	h.mu.Lock()
	l := h.links[nodeRaw]
	h.mu.Unlock()
	if l == nil || l.tr == nil {
		return probeOutcome{Detail: "node_link_gone"}
	}
	body, _ := json.Marshal(providerEvent{Provider: provider, DetectedAt: h.now()})
	req, err := http.NewRequestWithContext(pctx, http.MethodPost,
		"http://"+nodeRaw+"/status?provider_probe=1", bytes.NewReader(body))
	if err != nil {
		return probeOutcome{Detail: "transport"}
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := l.tr.RoundTrip(req)
	if err != nil {
		if errors.Is(pctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
			return probeOutcome{Detail: "timeout"}
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return probeOutcome{Detail: "timeout"}
		}
		return probeOutcome{Detail: "transport"}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return probeOutcome{Detail: fmt.Sprintf("http_%d", resp.StatusCode), StatusCode: resp.StatusCode}
	}
	var reply struct {
		Probe      bool   `json:"probe"`
		OK         bool   `json:"ok"`
		StatusCode int    `json:"statusCode"`
		Error      string `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&reply); err != nil || !reply.Probe {
		// An older node answers /status with its normal status JSON; treat the
		// missing probe marker as a failed (unsupported) probe and reschedule
		// one full block interval later, never in a tight loop.
		return probeOutcome{Detail: "unsupported_control"}
	}
	if reply.OK {
		return probeOutcome{OK: true, StatusCode: reply.StatusCode}
	}
	detail := reply.Error
	if detail == "" {
		if reply.StatusCode != 0 {
			detail = fmt.Sprintf("http_%d", reply.StatusCode)
		} else {
			detail = "failed"
		}
	}
	return probeOutcome{Detail: detail, StatusCode: reply.StatusCode}
}

func formatStatusTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// OpenDesignStatus returns the shared OpenDesign block and probe state for
// /status.
func (h *Hub) OpenDesignStatus() *status.OpenDesignStatus {
	states := h.ProviderStateSnapshot()
	out := &status.OpenDesignStatus{Accounts: make([]status.OpenDesignAccountStatus, 0, len(states))}
	var minUntil, minNext time.Time
	for _, st := range states {
		acct := status.OpenDesignAccountStatus{
			Account:         st.Account,
			Blocked:         st.Blocked,
			BlockedUntil:    formatStatusTime(st.BlockedUntil),
			NextProbeAt:     formatStatusTime(st.NextProbeAt),
			LastProbeResult: st.LastProbeResult,
			LastProbeError:  st.LastProbeError,
			LastProbeAt:     formatStatusTime(st.LastProbeAt),
			ProbeAttempts:   st.ProbeAttempts,
			RecoveredAt:     formatStatusTime(st.RecoveredAt),
			LastBlockedAt:   formatStatusTime(st.LastBlockedAt),
			Revision:        st.Revision,
			UpdatedAt:       formatStatusTime(st.UpdatedAt),
			ProbeClaimedBy:  st.ProbeClaimedBy,
			ProbeClaimUntil: formatStatusTime(st.ProbeClaimUntil),
		}
		out.Accounts = append(out.Accounts, acct)
		if st.Blocked {
			out.Blocked = true
			if !st.BlockedUntil.IsZero() && (minUntil.IsZero() || st.BlockedUntil.Before(minUntil)) {
				minUntil = st.BlockedUntil
			}
			if !st.NextProbeAt.IsZero() && (minNext.IsZero() || st.NextProbeAt.Before(minNext)) {
				minNext = st.NextProbeAt
			}
		}
	}
	out.BlockedUntil = formatStatusTime(minUntil)
	out.NextProbeAt = formatStatusTime(minNext)
	return out
}

func (h *Hub) recordPlacementStatus(rule, branch, selected, account, hint, reason string) {
	ps := &status.PlacementStatus{
		Rule:            rule,
		Branch:          branch,
		Selected:        selected,
		ProviderAccount: account,
		ProviderHint:    hint,
		Reason:          reason,
		At:              formatStatusTime(h.now()),
	}
	h.placementMu.Lock()
	h.lastPlacement = ps
	h.placementMu.Unlock()
}

// PlacementStatus returns the last placement decision of this hub.
func (h *Hub) PlacementStatus() *status.PlacementStatus {
	h.placementMu.Lock()
	defer h.placementMu.Unlock()
	if h.lastPlacement == nil {
		return nil
	}
	cp := *h.lastPlacement
	return &cp
}
