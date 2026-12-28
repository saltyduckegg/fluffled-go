package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"strings"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/status"
)

// OpenDesign placement rule constants. The explicit time-share branch wins:
// there is no separate numeric 10x weight folded into the original
// pace-weighted draw. When an OpenDesign candidate is usable, its share of
// new-session first placements depends on Beijing time: during 09:00-11:00
// and 14:00-18:00 the peak share applies (default 95%), and all other hours
// use the off-peak share (default 50%). The OpenDesign draw ignores its pace,
// headroom, target and weekly-full usage snapshot; its only goal is exhausting
// weekly quota. The remaining share draws the original pace-weighted pool over
// non-OpenDesign accounts. When no OpenDesign candidate is usable, 100% of
// placements use the original pool.
const (
	openDesignProviderName        = edge.OpenDesignProviderName
	defaultOpenDesignPeakShare    = 0.95
	defaultOpenDesignOffPeakShare = 0.50
	placementRuleOpenDesign       = "time-share"
	placementRuleOriginal         = "original"
	// placementRuleOpenDesignPriority and placementRuleOpencodePriority are the
	// time-independent strategies a request's top-level model selects. They
	// never use the Beijing share or window.
	placementRuleOpenDesignPriority = string(edge.ModelStrategyOpenDesign)
	placementRuleOpencodePriority   = string(edge.ModelStrategyOpencode)
	placementBranchOpenDesign       = "open-design"
	placementBranchNonOpenDesign    = "non-open-design"
	placementBranchOpencode         = "opencode-go"
	placementBranchFallback         = "fallback"
	placementWindowPeak             = "peak"
	placementWindowOffPeak          = "off-peak"
)

// beijingZone is fixed UTC+8: China has no daylight saving time, and the
// schedule must not depend on the host's local timezone or tzdata.
var beijingZone = time.FixedZone("UTC+8", 8*60*60)

// openDesignShareAt returns the OpenDesign share and named window for now in
// Beijing time. Peak windows are [09:00, 11:00) and [14:00, 18:00).
func (h *Hub) openDesignShareAt(now time.Time) (float64, string) {
	peak := defaultOpenDesignPeakShare
	if h != nil && h.OpenDesignPeakShare > 0 && h.OpenDesignPeakShare <= 1 {
		peak = h.OpenDesignPeakShare
	}
	offPeak := defaultOpenDesignOffPeakShare
	if h != nil && h.OpenDesignOffPeakShare > 0 && h.OpenDesignOffPeakShare <= 1 {
		offPeak = h.OpenDesignOffPeakShare
	}
	local := now.In(beijingZone)
	minutes := local.Hour()*60 + local.Minute()
	if (minutes >= 9*60 && minutes < 11*60) || (minutes >= 14*60 && minutes < 18*60) {
		return peak, placementWindowPeak
	}
	return offPeak, placementWindowOffPeak
}

func openDesignSharePct(share float64) int {
	return int(math.Round(share * 100))
}

func openDesignRuleReason(share float64, window string) string {
	return fmt.Sprintf("%s explicit open-design share=%d%% window=%s; ignores pace/headroom/weekly-full (consume weekly quota)",
		placementRuleOpenDesign, openDesignSharePct(share), window)
}

// openDesignPriorityReason is the selection reason of an explicit, time-
// independent OpenDesign priority placement.
func openDesignPriorityReason(branch string) string {
	return fmt.Sprintf("rule=%s branch=%s; time-independent open-design priority; ignores pace/headroom/weekly-full (consume weekly quota)",
		placementRuleOpenDesignPriority, branch)
}

// strategyReasonSuffix names the explicit strategy and its branch at the end of
// a weighted selection reason.
func strategyReasonSuffix(strategy edge.ModelStrategy, branch string) string {
	return fmt.Sprintf("; rule=%s branch=%s", string(strategy), branch)
}

// hubAccount is one independent placement account: either a legacy node-level
// account (Provider == "") or one configured provider deployment on a node or
// hub. Node is the raw routing id ("" means this hub).
type hubAccount struct {
	Node         string
	NodeDisplay  string
	Provider     string
	AccountID    string
	Entry        statusEntry
	Status       health.Status
	Usable       bool
	Reason       string
	IsOpenDesign bool
	provider     bool
	// usageUnknown marks a provider account with no usage snapshot of its own.
	// Its status carries no quota metrics, so placement draws it at the floor
	// weight instead of borrowing another provider's pace.
	usageUnknown bool
	// allowanceLimited marks an account made unusable by a rate or allowance
	// signal (429 cooldown, weekly-full, plan-spent block). A switch off such an
	// account is forwarded raw.
	allowanceLimited bool
}

// splitAccountID splits "node/provider" at the first slash.
func splitAccountID(account string) (node, provider string) {
	if i := strings.Index(account, "/"); i >= 0 {
		return account[:i], account[i+1:]
	}
	return account, ""
}

// accountIsOpencode reports whether an account id names the OpenCode Go route.
// A node or hub id with no provider segment is this deployment's OpenCode Go
// account (the legacy single-provider form). known is false for an empty or
// explicitly unknown account, where no switch direction can be proven.
func accountIsOpencode(account string) (opencode, known bool) {
	if account == "" || account == "unknown" {
		return false, false
	}
	node, prov := splitAccountID(account)
	if node == "" && prov == "" {
		return false, false
	}
	if prov == "" {
		return true, true
	}
	return prov == edge.OpencodeProviderName, true
}

// crossesOpencodeSwitch reports whether a switch between two accounts crosses
// the OpenCode/non-OpenCode boundary in either direction. Switches between two
// non-OpenCode providers, and switches whose old or new account is unknown, do
// not qualify: those keep today's summarize-or-refuse behavior.
func crossesOpencodeSwitch(oldAccount, newAccount string) bool {
	oldOpencode, oldKnown := accountIsOpencode(oldAccount)
	newOpencode, newKnown := accountIsOpencode(newAccount)
	if !oldKnown || !newKnown {
		return false
	}
	return oldOpencode != newOpencode
}

// providerLimitedByAllowance reports whether a provider status entry describes
// a rate or allowance limit: a 429 cooldown, a weekly-full window, or a
// plan-spent/blocked reason.
func providerLimitedByAllowance(ps providerStatusEntry) bool {
	switch ps.Reason {
	case "rate_limited", "weekly_full", "open_design_blocked":
		return true
	}
	return ps.Cooling || ps.WeeklyFull || ps.Blocked
}

// parseAccountID parses a node-level id or provider account id for this hub.
// "" and the hub's own id both name the hub itself (raw "").
func (h *Hub) parseAccountID(account string) (nodeRaw, nodeDisplay, provider, canonical string) {
	self := h.SelfID()
	if account == "" {
		return "", self, "", self
	}
	node, prov := splitAccountID(account)
	nodeRaw = node
	if node == self {
		nodeRaw = ""
	}
	canonical = node
	if prov != "" {
		canonical = node + "/" + prov
	}
	return nodeRaw, canonical, prov, canonical
}

// storedAffinity is the value kept in the hub affinity map for an account.
// The hub's own legacy account keeps "" for compatibility with older records;
// provider accounts are stored by their full account id.
func storedAffinity(canonical, selfID string) string {
	if canonical == selfID {
		return ""
	}
	return canonical
}

// sameAccount compares two account identifiers after canonicalizing the hub's
// own legacy aliases ("" and the hub id are the same account).
func (h *Hub) sameAccount(a, b string) bool {
	_, _, _, ca := h.parseAccountID(a)
	_, _, _, cb := h.parseAccountID(b)
	return ca == cb
}

func accountCanonicalID(nodeRaw, provider, selfID string) string {
	node := nodeRaw
	if node == "" {
		node = selfID
	}
	if provider == "" {
		return node
	}
	return node + "/" + provider
}

func providerEntriesFromStatuses(list []status.ProviderStatus) []providerStatusEntry {
	out := make([]providerStatusEntry, 0, len(list))
	for _, ps := range list {
		out = append(out, providerStatusEntry{
			Name:       ps.Name,
			Usable:     ps.Usable,
			OK:         ps.OK,
			Blocked:    ps.Blocked,
			Cooling:    ps.Cooling,
			WeeklyFull: ps.WeeklyFull,
			Headroom:   ps.Headroom,
			MonthlyPct: float64(ps.Windows.Monthly.Percent) / 100,
			ResetAt:    ps.Windows.Monthly.ResetsAt,
			Reason:     ps.Reason,
			Fresh:      ps.Fresh,
		})
	}
	return out
}

func decodeProviderStatuses(raw json.RawMessage) []providerStatusEntry {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	var list []struct {
		Name       string  `json:"name"`
		Usable     bool    `json:"usable"`
		OK         *bool   `json:"ok"`
		Blocked    bool    `json:"blocked"`
		Cooling    bool    `json:"cooling"`
		WeeklyFull bool    `json:"weeklyFull"`
		Headroom   float64 `json:"headroom"`
		Reason     string  `json:"reason"`
		Fresh      *bool   `json:"fresh"`
		Windows    struct {
			Monthly struct {
				Percent  int       `json:"percent"`
				ResetsAt time.Time `json:"resetsAt"`
			} `json:"monthly"`
		} `json:"windows"`
	}
	if err := json.Unmarshal(raw, &list); err != nil || len(list) == 0 {
		return nil
	}
	out := make([]providerStatusEntry, 0, len(list))
	for _, p := range list {
		if p.Name == "" {
			continue
		}
		fresh := true
		if p.Fresh != nil {
			fresh = *p.Fresh
		}
		ok := true
		if p.OK != nil {
			ok = *p.OK
		}
		out = append(out, providerStatusEntry{
			Name:       p.Name,
			Usable:     p.Usable,
			OK:         ok,
			Blocked:    p.Blocked,
			Cooling:    p.Cooling,
			WeeklyFull: p.WeeklyFull,
			Headroom:   p.Headroom,
			MonthlyPct: float64(p.Windows.Monthly.Percent) / 100,
			ResetAt:    p.Windows.Monthly.ResetsAt,
			Reason:     p.Reason,
			Fresh:      fresh,
		})
	}
	return out
}

// accountsForEntry turns one node/hub status into its placement accounts.
// A legacy status without providers[] yields one legacy account with no
// provider hint; a providers[] status yields one account per provider.
func (h *Hub) accountsForEntry(nodeRaw string, e statusEntry, now time.Time) []hubAccount {
	self := h.SelfID()
	nodeDisplay := nodeRaw
	if nodeRaw == "" {
		nodeDisplay = self
	}
	if len(e.providers) == 0 {
		reason := legacyAccountReason(e)
		return []hubAccount{{
			Node:        nodeRaw,
			NodeDisplay: nodeDisplay,
			AccountID:   nodeDisplay,
			Entry:       e,
			Status:      e.s,
			Usable:      reason == "",
			Reason:      reason,
		}}
	}
	out := make([]hubAccount, 0, len(e.providers))
	for _, ps := range e.providers {
		acct := h.accountFromProvider(nodeRaw, nodeDisplay, e, ps, now)
		if acct.AccountID != "" {
			out = append(out, acct)
		}
	}
	return out
}

func (h *Hub) accountFromProvider(nodeRaw, nodeDisplay string, e statusEntry, ps providerStatusEntry, now time.Time) hubAccount {
	id := accountCanonicalID(nodeRaw, ps.Name, h.SelfID())
	acct := hubAccount{
		Node:         nodeRaw,
		NodeDisplay:  nodeDisplay,
		Provider:     ps.Name,
		AccountID:    id,
		provider:     true,
		IsOpenDesign: ps.Name == openDesignProviderName,
	}
	if acct.IsOpenDesign {
		st := health.Status{
			MonthlyPct: ps.MonthlyPct,
			ResetAt:    ps.ResetAt,
			Headroom:   ps.Headroom,
		}
		acct.Status = st
		sharedBlocked, _ := h.openDesignAccountBlock(id)
		allowance := sharedBlocked || ps.Blocked || providerLimitedByAllowance(ps)
		reason := ""
		switch {
		case e.draining:
			reason = "draining"
		case !e.serveLocal || e.egressFailed || e.s.EgressFailed:
			reason = "egress failed"
		case sharedBlocked:
			reason = "open-design blocked"
		case ps.Blocked || ps.Reason == "open_design_blocked":
			reason = "open-design blocked"
		case ps.Cooling || ps.Reason == "rate_limited" || ps.Reason == "egress_cooling" ||
			ps.Reason == "egress_failure" || ps.Reason == "unavailable" || ps.Reason == "unusable":
			// Weekly-full, headroom, pace and snapshot freshness are ignored
			// for OpenDesign: its only goal is exhausting weekly quota.
			reason = "unavailable"
		case !ps.Usable && !ps.WeeklyFull && ps.Reason != "weekly_full":
			// A node-reported blocked or unusable provider stays unavailable
			// even when the hub shared state has no block record yet.
			reason = "unavailable"
		}
		acct.Reason = reason
		acct.Usable = reason == ""
		acct.allowanceLimited = reason != "" && allowance
		entry := e
		entry.s = st
		entry.providers = nil
		entry.stale = false
		acct.Entry = entry
		return acct
	}

	st := e.s
	ownSnapshot := ps.hasSnapshot()
	if ownSnapshot {
		// Use this provider's own snapshot, including zero headroom (exhausted)
		// and its own freshness; the node-level fields can belong to another
		// provider and must not leak into this account.
		st.MonthlyPct = ps.MonthlyPct
		if !ps.ResetAt.IsZero() {
			st.ResetAt = ps.ResetAt
		}
		st.Headroom = ps.Headroom
		if ps.OK {
			st.Stale = !ps.Fresh
		}
	} else {
		// No usage snapshot of its own: do not inherit the node-level snapshot,
		// staleness or headroom, which may belong to another provider. Empty
		// usage_url is supported, so the provider's own status decides whether
		// it is usable; its usage metrics stay unknown.
		st = health.Status{}
	}
	acct.Status = st
	acct.usageUnknown = !ownSnapshot
	allowance := providerLimitedByAllowance(ps)
	reason := ""
	// Only node-wide conditions come from the node entry; freshness and
	// headroom are checked from this provider's own state below.
	switch {
	case e.draining:
		reason = "draining"
	case e.s.EgressFailed || e.egressFailed:
		reason = "egress failed"
	case ps.Cooling || ps.Reason == "rate_limited" || ps.Reason == "egress_cooling" ||
		ps.Reason == "egress_failure" || ps.Reason == "unavailable" ||
		(ps.Reason == "weekly_full" || ps.WeeklyFull):
		reason = "unusable"
	case !ps.Usable && ps.Reason != "":
		reason = "unusable"
	case !ownSnapshot && !ps.Usable:
		// Without a snapshot there is no headroom gate; the provider's own
		// usable flag is its availability.
		reason = "unusable"
	case ownSnapshot && !health.Usable(st, 0.02):
		reason = "unusable"
	}
	acct.Reason = reason
	acct.Usable = reason == ""
	acct.allowanceLimited = reason == "unusable" && allowance
	entry := e
	entry.s = st
	entry.providers = nil
	// Node-level staleness belongs to whichever provider the top-level
	// snapshot came from; a provider account carries only its own state.
	entry.stale = false
	acct.Entry = entry
	return acct
}

// hasSnapshot reports whether this provider entry carries its own usage
// snapshot. Decoded and edge-built statuses set OK; tests that build entries as
// literals may leave it unset, so a positive field also counts as a snapshot.
func (ps providerStatusEntry) hasSnapshot() bool {
	if ps.OK {
		return true
	}
	return ps.Fresh || ps.Headroom > 0 || ps.MonthlyPct > 0 || !ps.ResetAt.IsZero()
}

// accountPace returns an account's placement pace, or -1 when its usage is
// unknown because it has no snapshot of its own.
func accountPace(acct hubAccount, target float64, now time.Time) float64 {
	if acct.usageUnknown {
		return -1
	}
	return health.Pace(acct.Status, target, now)
}

func placementNodeForAccount(acct hubAccount, pace float64, reason string) placementNode {
	if acct.usageUnknown {
		// A no-snapshot account has no metrics to report; leave them nil instead
		// of rendering the zero status as real usage.
		n := placementNode{ID: acct.AccountID, Reason: reason}
		if acct.provider {
			u := acct.Usable
			n.Usable = &u
			n.Provider = acct.Provider
			n.Hint = acct.Provider
		}
		return n
	}
	n := placementNodeMetrics(acct.AccountID, acct.Entry, pace, reason)
	if acct.provider {
		u := acct.Usable
		n.Usable = &u
		n.Provider = acct.Provider
		n.Hint = acct.Provider
	}
	return n
}

func legacyAccountReason(e statusEntry) string {
	switch {
	case e.draining:
		return "draining"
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

// pickWeightedHubAccount draws one account from a usable non-OpenDesign pool
// with the same pace weighting as selectNode's original pool. rnd is one draw
// value in [0,1).
func pickWeightedHubAccount(accounts []hubAccount, target float64, now time.Time, rnd float64) hubAccount {
	return pickWeightedAccount(accounts, target, now, rnd).account
}

// weightedAccountPick is one weighted placement draw: the chosen account, the
// drawn candidate's weight and share of the pool, and the account's pace.
type weightedAccountPick struct {
	account hubAccount
	weight  float64
	share   float64
	pace    float64
}

// pickWeightedAccount draws one account from a usable pool by the original
// pace weights used for non-OpenDesign placement.
func pickWeightedAccount(accounts []hubAccount, target float64, now time.Time, rnd float64) weightedAccountPick {
	cands := placementCandidatesFor(accounts)
	assignPlacementWeights(cands, target, now)
	idx := pickPlacement(cands, rnd)
	if idx < 0 {
		acct := accounts[0]
		return weightedAccountPick{account: acct, weight: 1, share: 1, pace: accountPace(acct, target, now)}
	}
	chosen := accounts[0]
	for _, a := range accounts {
		if a.AccountID == cands[idx].ID {
			chosen = a
			break
		}
	}
	total := 0.0
	for _, c := range cands {
		total += c.Weight
	}
	share := 0.0
	if total > 0 {
		share = cands[idx].Weight / total
	}
	return weightedAccountPick{
		account: chosen,
		weight:  cands[idx].Weight,
		share:   share,
		pace:    accountPace(chosen, target, now),
	}
}

// accountIsOpencodeGo reports whether a placement account belongs to the
// OpenCode Go family: a configured "opencode-go" provider account, or a
// provider-less legacy node/hub account (this deployment's own OpenCode Go
// key). OpenDesign, MiniMax and other named providers do not count.
func accountIsOpencodeGo(acct hubAccount) bool {
	if acct.provider {
		return acct.Provider == edge.OpencodeProviderName
	}
	return true
}

// explicitStrategyPlacement applies a time-independent strategy to a usable
// account list. OpenDesign priority draws uniformly among usable OpenDesign
// accounts, ignoring pace, headroom, target and weekly-full; OpenCode priority
// uses the pace-weighted draw among usable OpenCode Go accounts. When the
// preferred family is unavailable both fall back to the original pace-weighted
// pool over every remaining usable account. It reports the chosen account and
// the branch the strategy took, and false for the default strategy (or an
// empty pool).
func (h *Hub) explicitStrategyPlacement(usable []hubAccount, strategy edge.ModelStrategy, now time.Time) (weightedAccountPick, string, bool) {
	if len(usable) == 0 {
		return weightedAccountPick{}, "", false
	}
	switch strategy {
	case edge.ModelStrategyOpenDesign:
		var preferred []hubAccount
		for _, a := range usable {
			if a.IsOpenDesign {
				preferred = append(preferred, a)
			}
		}
		if len(preferred) == 0 {
			return pickWeightedAccount(usable, h.targetPct, now, h.rnd()), placementBranchFallback, true
		}
		chosen := preferred[0]
		if len(preferred) > 1 {
			idx := int(h.rnd() * float64(len(preferred)))
			if idx >= len(preferred) {
				idx = len(preferred) - 1
			}
			chosen = preferred[idx]
		}
		return weightedAccountPick{
			account: chosen,
			weight:  1,
			share:   1,
			pace:    accountPace(chosen, h.targetPct, now),
		}, placementBranchOpenDesign, true
	case edge.ModelStrategyOpencode:
		var preferred []hubAccount
		for _, a := range usable {
			if accountIsOpencodeGo(a) {
				preferred = append(preferred, a)
			}
		}
		if len(preferred) == 0 {
			return pickWeightedAccount(usable, h.targetPct, now, h.rnd()), placementBranchFallback, true
		}
		return pickWeightedAccount(preferred, h.targetPct, now, h.rnd()), placementBranchOpencode, true
	default:
		return weightedAccountPick{}, "", false
	}
}

// selectFallbackAccount chooses this hub's own account for a local fallback
// after a peer failed, using the default availability and time-share selection
// rules. It returns false when no own account is usable, so a fallback never
// bypasses a block or stale/egress failure by letting the edge pick unguided.
func (h *Hub) selectFallbackAccount(self statusEntry, now time.Time) (hubAccount, bool) {
	acct, _, _, ok := h.selectFallbackAccountStrategy(self, now, edge.ModelStrategyDefault)
	return acct, ok
}

// selectFallbackAccountStrategy is selectFallbackAccount with the request's
// explicit strategy: the strategy's preferred family first, then the original
// pace-weighted pool. It also reports the rule and branch for the fallback
// summary and log. A legacy hub with no provider accounts keeps its single
// account with an empty provider.
func (h *Hub) selectFallbackAccountStrategy(self statusEntry, now time.Time, strategy edge.ModelStrategy) (hubAccount, string, string, bool) {
	accts := h.accountsForEntry("", self, now)
	if len(accts) == 1 && !accts[0].provider {
		// Legacy single-account hubs keep their existing unguided local
		// fallback behavior. An explicit strategy still names its rule in the
		// log; the only account is a provider-less OpenCode Go account.
		if strategy == edge.ModelStrategyDefault {
			return accts[0], placementRuleOriginal, placementBranchNonOpenDesign, true
		}
		branch := placementBranchFallback
		if strategy == edge.ModelStrategyOpencode {
			branch = placementBranchOpencode
		}
		return accts[0], string(strategy), branch, true
	}
	usable := make([]hubAccount, 0, len(accts))
	for _, acct := range accts {
		if !acct.Usable || acct.Reason != "" {
			continue
		}
		usable = append(usable, acct)
	}
	if len(usable) == 0 {
		return hubAccount{}, "", "", false
	}
	if pick, branch, ok := h.explicitStrategyPlacement(usable, strategy, now); ok {
		return pick.account, string(strategy), branch, true
	}
	var odList, nonOD []hubAccount
	for _, a := range usable {
		if a.IsOpenDesign {
			odList = append(odList, a)
		} else {
			nonOD = append(nonOD, a)
		}
	}
	if len(odList) > 0 {
		share, _ := h.openDesignShareAt(now)
		roll := h.rnd()
		if roll < share || len(nonOD) == 0 {
			chosen := odList[0]
			if len(odList) > 1 {
				idx := int(h.rnd() * float64(len(odList)))
				if idx >= len(odList) {
					idx = len(odList) - 1
				}
				chosen = odList[idx]
			}
			return chosen, placementRuleOpenDesign, placementBranchOpenDesign, true
		}
		return pickWeightedHubAccount(nonOD, h.targetPct, now, h.rnd()), placementRuleOpenDesign, placementBranchNonOpenDesign, true
	}
	return pickWeightedHubAccount(nonOD, h.targetPct, now, h.rnd()), placementRuleOriginal, placementBranchNonOpenDesign, true
}

// lookupAccount returns the account for a raw node id and provider name
// ("" for the legacy node-level account). It reads the status through entryOf.
func (h *Hub) lookupAccount(ctx context.Context, nodeRaw, provider string) (hubAccount, statusEntry, bool) {
	e, ok := h.entryOf(ctx, nodeRaw)
	if !ok {
		return hubAccount{}, statusEntry{}, false
	}
	accounts := h.accountsForEntry(nodeRaw, e, h.now())
	for _, acct := range accounts {
		if acct.Provider == provider {
			return acct, e, true
		}
	}
	return hubAccount{}, e, false
}

// accountsForNode returns every account exposed by a node/hub status.
func (h *Hub) accountsForNode(ctx context.Context, nodeRaw string, now time.Time) ([]hubAccount, statusEntry, bool) {
	e, ok := h.entryOf(ctx, nodeRaw)
	if !ok {
		return nil, statusEntry{}, false
	}
	return h.accountsForEntry(nodeRaw, e, now), e, true
}

// logCandidate is kept separate so selectNode's existing log format stays
// identical for legacy accounts while provider accounts add provider/rule
// columns.
func logCandidate(prefix, name string, e statusEntry, pace float64, usageUnknown bool, fields, extra string, usable bool, reason string) {
	log.Printf("%s %s %s usable=%t%s %s%s",
		prefix, name, placementMetricsLog(e, pace, usageUnknown), usable, extra, fields, logReason(reason))
}
