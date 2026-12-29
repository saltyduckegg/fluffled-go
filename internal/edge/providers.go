package edge

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/status"
)

// Provider selection reasons. They are written to logs and /status and never
// contain credentials.
const (
	reasonWeeklyFull        = "weekly_full"
	reasonRateLimited       = "rate_limited"
	reasonOpenDesignBlocked = "open_design_blocked"
	reasonEgressCool        = "egress_cooling"
	reasonEgressFailed      = "egress_failure"
	reasonUnavailable       = "unavailable"
	// reasonHintUnavailable marks a usable provider that was not tried because
	// the hub-selected provider hint was already unavailable before any attempt.
	// It must not be reported as plain "unavailable".
	reasonHintUnavailable = "hint_unavailable"
)

// OpenDesignProviderName is the configured provider name that identifies an
// OpenDesign deployment for special placement and the five-hour block.
const OpenDesignProviderName = "open-design"

// OpencodeProviderName is the configured provider name that identifies the
// OpenCode Go account. A rate-limit switch between OpenCode and another
// provider is forwarded raw; switches between two other providers are not.
const OpencodeProviderName = "opencode-go"

// providerSessionCap bounds the per-session provider stickiness table.
const providerSessionCap = 8192

// providerRuntime is one configured provider and its runtime state. Its
// mutable fields are guarded by Edge.provMu.
type providerRuntime struct {
	cfg config.Provider
	key string

	usageSnap             meter.Snapshot
	usageOK               bool
	usageErr              string
	usageLastFail         time.Time
	cooldownUntil         time.Time
	lastError             string
	lastUnavailableReason string
	selectedAt            time.Time
	selections            int

	// OpenDesign five-hour block and probe state. Only open-design providers
	// use these fields.
	odBlocked         bool
	odBlockedUntil    time.Time
	odNextProbeAt     time.Time
	odLastProbeResult string
	odLastProbeError  string
	odLastProbeAt     time.Time
	odProbeAttempts   int
	odRecoveredAt     time.Time
	odLastBlockedAt   time.Time
	// odBlockGen advances on every new block and every applied probe result.
	// A probe only applies to the generation it was started against.
	odBlockGen uint64
}

// providerSession records the provider a session/conversation is stuck to.
type providerSession struct {
	provider       string
	conversation   string
	peakTokens     int
	fallbackReason string
	lastSeen       time.Time
}

type providerSkip struct {
	name   string
	reason string
}

type selectionInfo struct {
	mode           string
	coldReason     string
	fallbackReason string
	skipped        []providerSkip
	unavailable    []providerSkip
	recovery       bool
	recoveryReason string
	prevProvider   string
	rehomed        bool
	order          int
}

// buildProviders resolves the configured provider chain and reads each
// provider's own local key. A providers[] entry reads its own key_file; the
// legacy single-provider form uses the key argument passed to New.
func buildProviders(cfg *config.Config, key string) ([]*providerRuntime, error) {
	if cfg == nil {
		return nil, fmt.Errorf("missing config")
	}
	if len(cfg.Providers) > 0 {
		out := make([]*providerRuntime, len(cfg.Providers))
		for i := range cfg.Providers {
			p := cfg.Providers[i].Effective()
			if p.Name == "" {
				return nil, fmt.Errorf("providers[%d].name is required", i)
			}
			k, err := config.ReadSecret(p.KeyFile)
			if err != nil {
				return nil, fmt.Errorf("providers[%d] %q key_file: %w", i, p.Name, err)
			}
			out[i] = &providerRuntime{cfg: p, key: k}
		}
		return out, nil
	}
	p := cfg.Provider
	if p.Name == "" {
		p.Name = "upstream"
	}
	if p.CooldownSeconds == 0 {
		p.CooldownSeconds = config.DefaultProviderCooldownSeconds
	}
	k := key
	if k == "" && cfg.KeyFile != "" {
		read, err := config.ReadSecret(cfg.KeyFile)
		if err != nil {
			return nil, err
		}
		k = read
	}
	return []*providerRuntime{{cfg: p, key: k}}, nil
}

func (e *Edge) nowTime() time.Time {
	if e != nil && e.now != nil {
		return e.now()
	}
	return time.Now()
}

// SetNow replaces the clock used for provider cooldowns and snapshot
// freshness. It is intended for tests; a nil clock restores time.Now.
func (e *Edge) SetNow(now func() time.Time) { e.now = now }

func (e *Edge) usageMaxAge() time.Duration {
	if e != nil && e.cfg != nil && e.cfg.StatusMaxAgeSeconds > 0 {
		return time.Duration(e.cfg.StatusMaxAgeSeconds) * time.Second
	}
	return 300 * time.Second
}

// primaryProviderConfig is the first provider's config, or the legacy provider
// block when the edge was built directly in a test without New.
func (e *Edge) primaryProviderConfig() config.Provider {
	if e == nil {
		return config.Provider{}
	}
	if len(e.providers) > 0 {
		return e.providers[0].cfg
	}
	if e.cfg != nil {
		return e.cfg.Provider
	}
	return config.Provider{}
}

func (p *providerRuntime) cooldown() time.Duration {
	if p.cfg.CooldownSeconds > 0 {
		return secondsDuration(p.cfg.CooldownSeconds)
	}
	return time.Duration(config.DefaultProviderCooldownSeconds) * time.Second
}

// secondsDuration converts seconds to a Duration, clamping values that would
// overflow time.Duration to the largest representable duration.
func secondsDuration(seconds int) time.Duration {
	if seconds <= 0 {
		return 0
	}
	const maxSeconds = int64((1<<63 - 1) / int64(time.Second))
	if int64(seconds) > maxSeconds {
		return time.Duration(1<<63 - 1)
	}
	return time.Duration(seconds) * time.Second
}

// providerWeeklyFullLocked reports whether the provider's fresh usage snapshot
// says its weekly window is exhausted. A missing snapshot, a stale snapshot,
// or a snapshot without a weekly reading does not trigger fallback.
func (e *Edge) providerWeeklyFullLocked(p *providerRuntime, now time.Time) bool {
	if !p.usageOK {
		return false
	}
	snap := p.usageSnap
	if !snap.FetchedAt.IsZero() && now.Sub(snap.FetchedAt) > e.usageMaxAge() {
		return false
	}
	return snap.WeeklyFull()
}

// localBlockClearableLocked reports whether a completed provider response may
// clear the node router's local block for p. The caller must hold e.provMu so
// that an OpenDesign 429 cannot establish its edge block and router block
// between this check and the router clear. Only a 2xx on a provider that is
// not currently blocked or cooling proves recovery; an in-flight success that
// started before an OpenDesign 429 must not clear the five-hour block set by
// that 429.
func (e *Edge) localBlockClearableLocked(p *providerRuntime, now time.Time) bool {
	if p == nil {
		return false
	}
	if p.cfg.Name == OpenDesignProviderName && p.odBlocked {
		return false
	}
	if now.Before(p.cooldownUntil) {
		return false
	}
	if p.cfg.Name != OpenDesignProviderName && e.providerWeeklyFullLocked(p, now) {
		return false
	}
	return true
}

// providerReasonLocked returns why a provider cannot serve right now, or "".
func (e *Edge) providerReasonLocked(p *providerRuntime, now time.Time, egressOK bool) string {
	if !egressOK {
		return reasonEgressCool
	}
	if now.Before(p.cooldownUntil) {
		return reasonRateLimited
	}
	if p.cfg.Name == OpenDesignProviderName && e.openDesignUnavailableLocked(p) {
		return reasonOpenDesignBlocked
	}
	if e.providerWeeklyFullLocked(p, now) {
		return reasonWeeklyFull
	}
	return ""
}

// openDesignUnavailableLocked reports whether the OpenDesign provider is in its
// shared five-hour block or was reported blocked by a hub's shared state.
func (e *Edge) openDesignUnavailableLocked(p *providerRuntime) bool {
	if p.odBlocked {
		return true
	}
	if e.openDesignBlockChecker != nil {
		if blocked, _ := e.openDesignBlockChecker(p.cfg.Name); blocked {
			return true
		}
	}
	return false
}

func (e *Edge) providerByNameLocked(name string) (*providerRuntime, int) {
	for i, p := range e.providers {
		if p.cfg.Name == name {
			return p, i
		}
	}
	return nil, -1
}

// providerSessionKey names the stickiness record from the session affinity and
// true conversation id. A new conversation under the same affinity gets its
// own record, so it is a cold point while the parent conversation keeps its
// provider.
func providerSessionKey(affinity, conversation string) string {
	if affinity == "" {
		return conversation
	}
	if conversation != "" && conversation != affinity {
		return affinity + "\x00" + conversation
	}
	return affinity
}

// isColdPoint reports whether a request is a new session/conversation or a
// context compaction boundary for the recorded provider affinity.
func (e *Edge) isColdPoint(sessionKey, conversation string, tokens int) (bool, string) {
	if sessionKey == "" {
		return true, "new_session"
	}
	e.provMu.Lock()
	defer e.provMu.Unlock()
	rec := e.provSessions[sessionKey]
	if rec == nil {
		return true, "new_session"
	}
	if conversation != "" && rec.conversation != "" && conversation != rec.conversation {
		return true, "new_conversation"
	}
	if rec.peakTokens > 0 && tokens > 0 && tokens*2 < rec.peakTokens {
		return true, "compaction"
	}
	return false, ""
}

func formatProviderSkips(skips []providerSkip) string {
	parts := make([]string, 0, len(skips))
	for _, s := range skips {
		parts = append(parts, s.name+":"+s.reason)
	}
	return "[" + strings.Join(parts, "; ") + "]"
}

// selectProvider chooses the provider for one attempt. A cold point or new
// session selects the first usable provider in priority order, or the
// strategy's preferred provider family when the request names an explicit
// strategy; otherwise the session sticks to its recorded provider while that
// provider is usable. Every state change is logged with provider names and
// reasons, never credentials.
func (e *Edge) selectProvider(sessionKey, conversation string, tokens int, cold bool, tried map[string]bool, strategy ModelStrategy, forced ...string) (*providerRuntime, selectionInfo) {
	hint := ""
	if len(forced) > 0 {
		hint = forced[0]
	}
	now := e.nowTime()
	e.provMu.Lock()
	// A process-wide egress cooldown still allows one half-open probe per
	// request, before any provider has been tried. Without this, a transient
	// network blip marks every provider on the node unusable and returns 503
	// without ever dialing an upstream.
	egressOK := e.egress == nil || e.egress.ServeLocal() || len(tried) == 0
	var rec *providerSession
	if sessionKey != "" {
		rec = e.provSessions[sessionKey]
	}
	coldReason := ""
	if rec == nil {
		cold = true
		coldReason = "new_session"
	} else if cold {
		if rec.peakTokens > 0 && tokens > 0 && tokens*2 < rec.peakTokens {
			coldReason = "compaction"
		} else {
			coldReason = "cold_point"
		}
	}

	// Per-provider effective reason for this attempt: current unusable state,
	// or a provider already tried in this request.
	eff := make([]string, len(e.providers))
	for i, p := range e.providers {
		r := e.providerReasonLocked(p, now, egressOK)
		// A hub-selected OpenDesign account must be tried even when its usage
		// snapshot says weekly_full: exhausting that weekly quota is its sole
		// placement goal, and a real 429 starts the shared block.
		if r == reasonWeeklyFull && hint != "" && p.cfg.Name == hint && p.cfg.Name == OpenDesignProviderName {
			r = ""
		}
		if r == "" && tried != nil && tried[p.cfg.Name] {
			if p.lastUnavailableReason != "" {
				r = p.lastUnavailableReason
			} else {
				r = reasonUnavailable
			}
		}
		eff[i] = r
		if r != "" {
			p.lastUnavailableReason = r
		}
	}

	var info selectionInfo
	chosenIdx := -1
	forcedIdx := -1
	hintUnavailable := false
	if hint != "" {
		if _, idx := e.providerByNameLocked(hint); idx >= 0 && (tried == nil || !tried[hint]) {
			if eff[idx] == "" {
				forcedIdx = idx
			} else {
				// The hub-selected provider is already unavailable before any
				// attempt: do not silently serve the raw request on another
				// provider locally. A transparent fallback is only allowed
				// after a 429 on the hinted request itself.
				hintUnavailable = true
			}
		}
	}
	if forcedIdx >= 0 {
		chosenIdx = forcedIdx
		info.mode = "forced"
	}
	if !hintUnavailable {
		if chosenIdx < 0 && !cold && rec != nil {
			if _, recIdx := e.providerByNameLocked(rec.provider); recIdx >= 0 && eff[recIdx] == "" {
				chosenIdx = recIdx
				info.mode = "sticky"
			}
		}
		if chosenIdx < 0 {
			// An explicit strategy prefers its provider family on a cold or
			// new selection, before the configured priority order. A
			// hub-provided hint always wins, and a warm session keeps its
			// provider above. A preferred family with no usable provider falls
			// through to the configured order.
			if strategy != ModelStrategyDefault && (cold || rec == nil) && hint == "" {
				if preferred := e.strategyProviderIndex(strategy, eff); preferred >= 0 {
					chosenIdx = preferred
					if cold {
						info.mode = "cold"
					} else {
						info.mode = "new"
					}
				}
			}
		}
		if chosenIdx < 0 {
			for i := range e.providers {
				if eff[i] == "" {
					chosenIdx = i
					break
				}
			}
			if chosenIdx >= 0 {
				if cold {
					info.mode = "cold"
				} else if rec != nil {
					info.mode = "fallback"
				} else {
					info.mode = "new"
				}
				if hint != "" && chosenIdx >= 0 && e.providers[chosenIdx].cfg.Name != hint {
					info.mode = "fallback"
				}
			}
		}
	}
	if chosenIdx < 0 || eff[chosenIdx] != "" {
		info.mode = "none"
		info.coldReason = coldReason
		for i, p := range e.providers {
			r := eff[i]
			if r == "" {
				if hintUnavailable {
					r = reasonHintUnavailable
				} else {
					r = reasonUnavailable
				}
			}
			info.unavailable = append(info.unavailable, providerSkip{name: p.cfg.Name, reason: r})
		}
		if rec != nil {
			info.prevProvider = rec.provider
		}
		e.provMu.Unlock()
		log.Printf("provider: session=%s none available skipped=%s", sessionKeyOrDash(sessionKey), formatProviderSkips(info.unavailable))
		return nil, info
	}

	chosen := e.providers[chosenIdx]
	info.order = chosenIdx + 1
	info.coldReason = coldReason
	for i, p := range e.providers {
		if i == chosenIdx || eff[i] == "" {
			continue
		}
		info.skipped = append(info.skipped, providerSkip{name: p.cfg.Name, reason: eff[i]})
	}
	// A priority pick below a higher-priority unavailable provider is on
	// fallback. A sticky session keeps the fallback reason it already had. A
	// hub-forced provider is not a fallback decision by this node.
	if info.mode == "forced" {
		info.fallbackReason = ""
	} else if chosenIdx > 0 && (cold || rec == nil || rec.provider != chosen.cfg.Name) {
		for i := 0; i < chosenIdx; i++ {
			if eff[i] != "" {
				info.fallbackReason = eff[i]
				break
			}
		}
	} else if cold || rec == nil {
		info.fallbackReason = ""
	}

	prevProvider := ""
	wasFallback := false
	if rec != nil {
		prevProvider = rec.provider
		wasFallback = rec.fallbackReason != ""
	}
	if info.mode == "sticky" && rec != nil {
		info.fallbackReason = rec.fallbackReason
	}
	info.prevProvider = prevProvider

	if sessionKey != "" {
		if rec == nil {
			rec = &providerSession{}
			e.provSessions[sessionKey] = rec
			e.provSessionOrder = append(e.provSessionOrder, sessionKey)
			if len(e.provSessionOrder) > providerSessionCap {
				oldest := e.provSessionOrder[0]
				e.provSessionOrder = e.provSessionOrder[1:]
				delete(e.provSessions, oldest)
			}
		}
		if cold || prevProvider == "" {
			rec.provider = chosen.cfg.Name
			rec.conversation = conversation
			if cold {
				rec.peakTokens = tokens
			} else if tokens > rec.peakTokens {
				rec.peakTokens = tokens
			}
			rec.fallbackReason = info.fallbackReason
			if cold && prevProvider != "" && prevProvider != chosen.cfg.Name && wasFallback && info.fallbackReason == "" {
				info.rehomed = true
			}
		} else if prevProvider == chosen.cfg.Name {
			rec.fallbackReason = info.fallbackReason
			if conversation != "" {
				rec.conversation = conversation
			}
			if tokens > rec.peakTokens {
				rec.peakTokens = tokens
			}
		} else {
			rec.provider = chosen.cfg.Name
			rec.conversation = conversation
			if tokens > rec.peakTokens {
				rec.peakTokens = tokens
			}
			rec.fallbackReason = info.fallbackReason
			if wasFallback && info.fallbackReason == "" {
				info.rehomed = true
			}
		}
		rec.lastSeen = now
	}

	if chosen.lastUnavailableReason != "" {
		info.recovery = true
		switch chosen.lastUnavailableReason {
		case reasonWeeklyFull:
			info.recoveryReason = "weekly_window_reset"
		case reasonRateLimited:
			info.recoveryReason = "cooldown_expired"
		case reasonEgressCool, reasonEgressFailed:
			info.recoveryReason = "egress_recovered"
		default:
			info.recoveryReason = chosen.lastUnavailableReason
		}
		chosen.lastUnavailableReason = ""
	}
	chosen.selectedAt = now
	chosen.selections++
	e.activeProvider = chosen.cfg.Name
	e.activeFallbackReason = info.fallbackReason
	e.provMu.Unlock()

	sessionLabel := sessionKeyOrDash(sessionKey)
	line := fmt.Sprintf("provider: session=%s selected=%s order=%d mode=%s", sessionLabel, chosen.cfg.Name, info.order, info.mode)
	if strategy != ModelStrategyDefault {
		line += " rule=" + string(strategy)
	}
	if info.coldReason != "" {
		line += " cold=" + info.coldReason
	}
	if info.fallbackReason != "" {
		line += " fallback=" + info.fallbackReason
	}
	if len(info.skipped) > 0 {
		line += " skipped=" + formatProviderSkips(info.skipped)
	}
	if info.recovery {
		line += " recovery=" + info.recoveryReason
	}
	log.Print(line)
	if info.rehomed {
		log.Printf("provider: recovery session=%s provider=%s reason=%s", sessionLabel, chosen.cfg.Name, providerRecoveryReason(info))
	}
	return chosen, info
}

// strategyProviderIndex returns the index of the strategy's preferred provider
// family (first configured provider of that name) when it is currently usable,
// or -1. Only the exact configured provider names count: open-design and
// opencode-go.
func (e *Edge) strategyProviderIndex(strategy ModelStrategy, eff []string) int {
	preferred := ""
	switch strategy {
	case ModelStrategyOpenDesign:
		preferred = OpenDesignProviderName
	case ModelStrategyOpencode:
		preferred = OpencodeProviderName
	default:
		return -1
	}
	for i, p := range e.providers {
		if p.cfg.Name == preferred && eff[i] == "" {
			return i
		}
	}
	return -1
}

func providerRecoveryReason(info selectionInfo) string {
	if info.recovery && info.recoveryReason != "" {
		return info.recoveryReason
	}
	if info.coldReason != "" {
		return "rehomed_after_" + info.coldReason
	}
	return "rehomed"
}

func sessionKeyOrDash(key string) string {
	if key == "" {
		return "-"
	}
	return key
}

// anyOtherProviderUsable reports whether a provider not yet tried by this
// request is currently usable. It only reads state, so the caller can decide to
// fall back without changing selection or session bookkeeping.
func (e *Edge) anyOtherProviderUsable(tried map[string]bool) bool {
	now := e.nowTime()
	e.provMu.Lock()
	defer e.provMu.Unlock()
	egressOK := e.egress == nil || e.egress.ServeLocal()
	for _, p := range e.providers {
		if tried[p.cfg.Name] {
			continue
		}
		if e.providerReasonLocked(p, now, egressOK) == "" {
			return true
		}
	}
	return false
}

// recordCooldownAt marks a provider cooling for wait from now. A non-positive
// wait falls back to the provider's configured cooldown (default 60s). An
// existing later cooldown is never shortened.
func (e *Edge) recordCooldownAt(p *providerRuntime, wait time.Duration, now time.Time, logReason, errMsg string) time.Time {
	if wait <= 0 {
		wait = p.cooldown()
	}
	until := now.Add(wait)
	e.provMu.Lock()
	if until.After(p.cooldownUntil) {
		p.cooldownUntil = until
	} else {
		until = p.cooldownUntil
	}
	p.lastUnavailableReason = reasonRateLimited
	p.lastError = errMsg
	e.provMu.Unlock()
	log.Printf("provider: fallback provider=%s reason=%s cooldown=%s cooldown_until=%s",
		p.cfg.Name, logReason, wait.Round(time.Millisecond), until.Format(time.RFC3339))
	return until
}

// recordRateLimit marks a provider cooling after an upstream 429. A valid
// Retry-After delays the cooldown; otherwise the provider's configured
// cooldown (default 60s) applies.
func (e *Edge) recordRateLimit(p *providerRuntime, header http.Header) time.Time {
	now := e.nowTime()
	wait, ok := parseRetryAfter(header.Get("Retry-After"), now)
	if !ok {
		wait = p.cooldown()
	}
	return e.recordCooldownAt(p, wait, now, "rate_limited", "rate limited (HTTP 429)")
}

// recordQuotaLimit marks a provider cooling after an upstream HTTP 402
// allowance or wallet balance error. A valid Retry-After delays the cooldown;
// otherwise the provider's configured cooldown applies.
func (e *Edge) recordQuotaLimit(p *providerRuntime, header http.Header) time.Time {
	now := e.nowTime()
	wait, ok := parseRetryAfter(header.Get("Retry-After"), now)
	if !ok {
		wait = p.cooldown()
	}
	return e.recordCooldownAt(p, wait, now, "quota_exhausted", "quota exhausted (HTTP 402)")
}

// parseRetryAfter parses a Retry-After header in delta-seconds or HTTP-date
// form. Only a positive wait is valid. A huge delta-seconds value saturates to
// the largest representable duration instead of overflowing.
func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(value)
	if v == "" {
		return 0, false
	}
	if isPositiveDeltaSeconds(v) {
		const maxSeconds = int64((1<<63 - 1) / int64(time.Second))
		if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
			if secs <= 0 {
				return 0, false
			}
			if secs > maxSeconds {
				return time.Duration(1<<63 - 1), true
			}
			return time.Duration(secs) * time.Second, true
		}
		// Digits only but beyond int64 or time.Duration range: saturate.
		return time.Duration(1<<63 - 1), true
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := t.Sub(now); d > 0 {
			return d, true
		}
	}
	return 0, false
}

// isPositiveDeltaSeconds reports whether v is an unsigned decimal integer
// (optionally with a leading '+') representing a positive delta-seconds value.
func isPositiveDeltaSeconds(v string) bool {
	if v == "" {
		return false
	}
	if v[0] == '+' {
		v = v[1:]
		if v == "" {
			return false
		}
	}
	allZero := true
	for i := 0; i < len(v); i++ {
		if v[i] < '0' || v[i] > '9' {
			return false
		}
		if v[i] != '0' {
			allZero = false
		}
	}
	return !allZero
}

// markProviderError records a provider-level error for status and logs without
// delaying selection: an egress failure falls back within the same request.
func (e *Edge) markProviderError(p *providerRuntime, reason, message string) {
	e.provMu.Lock()
	p.lastUnavailableReason = reason
	p.lastError = message
	e.provMu.Unlock()
	log.Printf("provider: error provider=%s reason=%s", p.cfg.Name, reason)
}

// clearProviderError clears the last upstream error after a successful response.
func (e *Edge) clearProviderError(p *providerRuntime) {
	e.provMu.Lock()
	p.lastError = ""
	e.provMu.Unlock()
}

// SetProviderUsage records one provider's independently fetched usage snapshot
// or error. A failed fetch keeps the previous snapshot and sets the provider's
// own error without touching any other provider.
func (e *Edge) SetProviderUsage(name string, snap meter.Snapshot, err error) {
	if e == nil {
		return
	}
	now := e.nowTime()
	e.provMu.Lock()
	p, _ := e.providerByNameLocked(name)
	if p == nil {
		e.provMu.Unlock()
		return
	}
	wasFull := e.providerWeeklyFullLocked(p, now)
	if err != nil {
		p.usageErr = err.Error()
		p.usageLastFail = now
	} else {
		p.usageSnap = snap
		p.usageOK = true
		p.usageErr = ""
	}
	nowFull := e.providerWeeklyFullLocked(p, now)
	weeklyPct := p.usageSnap.Weekly.Percent
	e.provMu.Unlock()
	if err != nil {
		log.Printf("provider: usage provider=%s error=%v", name, err)
		return
	}
	if !wasFull && nowFull {
		log.Printf("provider: usage provider=%s state=weekly_full reason=weekly_full weekly_percent=%d", name, weeklyPct)
	} else if wasFull && !nowFull {
		log.Printf("provider: recovery provider=%s reason=weekly_window_reset weekly_percent=%d", name, weeklyPct)
	}
}

// SetProviderUsageFunc returns a fetch wrapper that stores a provider's result
// in the edge. The daemon's per-provider usage clients use it.
func (e *Edge) SetProviderUsageFunc(name string, fetch func(ctx context.Context) (meter.Snapshot, error)) func(ctx context.Context) (meter.Snapshot, error) {
	return func(ctx context.Context) (meter.Snapshot, error) {
		snap, err := fetch(ctx)
		e.SetProviderUsage(name, snap, err)
		return snap, err
	}
}

// ProviderStatuses returns the additive per-provider view for /status.
func (e *Edge) ProviderStatuses() []status.ProviderStatus {
	if e == nil {
		return nil
	}
	now := e.nowTime()
	e.provMu.Lock()
	defer e.provMu.Unlock()
	egressOK := e.egress == nil || e.egress.ServeLocal()
	out := make([]status.ProviderStatus, 0, len(e.providers))
	for i, p := range e.providers {
		currentReason := e.providerReasonLocked(p, now, egressOK)
		cooling := now.Before(p.cooldownUntil)
		weeklyFull := e.providerWeeklyFullLocked(p, now)
		fresh := false
		headroom := 0.0
		var windows meter.Snapshot
		if p.usageOK {
			windows = p.usageSnap
			headroom = p.usageSnap.Headroom()
			fresh = p.usageSnap.FetchedAt.IsZero() || now.Sub(p.usageSnap.FetchedAt) <= e.usageMaxAge()
		}
		ps := status.ProviderStatus{
			Name:       p.cfg.Name,
			Order:      i + 1,
			Model:      p.cfg.Model,
			Usable:     currentReason == "",
			Active:     p.cfg.Name == e.activeProvider,
			Cooling:    cooling,
			WeeklyFull: weeklyFull,
			Headroom:   headroom,
			Windows:    windows,
			OK:         p.usageOK,
			Fresh:      fresh,
			Reason:     currentReason,
			Selections: p.selections,
		}
		if cooling {
			ps.CooldownUntil = p.cooldownUntil.Format(time.RFC3339)
		}
		if p.usageErr != "" {
			ps.Error = p.usageErr
		} else if p.lastError != "" {
			ps.Error = p.lastError
		}
		if !p.selectedAt.IsZero() {
			ps.LastSelectedAt = p.selectedAt.Format(time.RFC3339)
		}
		if ps.Active {
			ps.FallbackReason = e.activeFallbackReason
		}
		if p.cfg.Name == OpenDesignProviderName {
			blocked := p.odBlocked
			blockedUntil := p.odBlockedUntil
			if e.openDesignBlockChecker != nil {
				if sharedBlocked, sharedUntil := e.openDesignBlockChecker(p.cfg.Name); sharedBlocked {
					blocked = true
					if sharedUntil.After(blockedUntil) {
						blockedUntil = sharedUntil
					}
				}
			}
			ps.Blocked = blocked
			if blocked && !blockedUntil.IsZero() {
				ps.BlockedUntil = blockedUntil.Format(time.RFC3339)
			}
			if !p.odNextProbeAt.IsZero() {
				ps.NextProbeAt = p.odNextProbeAt.Format(time.RFC3339)
			}
			ps.LastProbeResult = p.odLastProbeResult
			ps.LastProbeError = p.odLastProbeError
			if !p.odLastProbeAt.IsZero() {
				ps.LastProbeAt = p.odLastProbeAt.Format(time.RFC3339)
			}
			ps.ProbeAttempts = p.odProbeAttempts
			if !p.odRecoveredAt.IsZero() {
				ps.RecoveredAt = p.odRecoveredAt.Format(time.RFC3339)
			}
		}
		out = append(out, ps)
	}
	return out
}

// ActiveProvider returns the last selected provider name and its fallback
// reason (empty when the active provider is the preferred priority provider).
func (e *Edge) ActiveProvider() (string, string) {
	if e == nil {
		return "", ""
	}
	e.provMu.Lock()
	defer e.provMu.Unlock()
	return e.activeProvider, e.activeFallbackReason
}

// rewriteRequestModel replaces the top-level "model" field of a JSON object
// body. A provider's configured model wins verbatim. Without one, a recognized
// strategy model id is normalized to the base model so no -opendesign/-opencode
// suffix reaches an upstream; the base model and unknown client models pass
// through unchanged. Non-JSON and non-object bodies pass through unchanged.
func rewriteRequestModel(body []byte, model string) []byte {
	if len(body) == 0 {
		return body
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
		return body
	}
	if model == "" {
		clientModel, ok := requestModel(body)
		if !ok {
			return body
		}
		model = NormalizedModel(clientModel)
		if model == clientModel {
			return body
		}
	}
	raw, err := json.Marshal(model)
	if err != nil {
		return body
	}
	if existing, ok := obj["model"]; ok && string(existing) == string(raw) {
		return body
	}
	obj["model"] = raw
	out, err := json.Marshal(obj)
	if err != nil {
		return body
	}
	return out
}
