package edge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/status"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

// DefaultOpenDesignBlock is the default OpenDesign window-exhaustion block and
// failed-probe reschedule interval when upstream gives no usable Retry-After
// or retryAt. Five hours.
const DefaultOpenDesignBlock = 5 * time.Hour

// DefaultOpenDesignProbeTimeout bounds one minimal probe inference request.
const DefaultOpenDesignProbeTimeout = 10 * time.Second

// ProbeResult is the outcome of one hub-requested minimal OpenDesign probe.
type ProbeResult struct {
	Provider   string    `json:"provider,omitempty"`
	OK         bool      `json:"ok"`
	StatusCode int       `json:"statusCode,omitempty"`
	Error      string    `json:"error,omitempty"`
	At         time.Time `json:"at,omitempty"`
}

// SetOpenDesignBlockDuration overrides the five-hour block and failed-probe
// reschedule interval. Intended for tests; zero keeps the default.
func (e *Edge) SetOpenDesignBlockDuration(d time.Duration) {
	if e != nil && d > 0 {
		e.openDesignBlock = d
	}
}

// SetProbeTimeout overrides the minimal probe request timeout. Intended for
// tests; zero keeps the default.
func (e *Edge) SetProbeTimeout(d time.Duration) {
	if e != nil && d > 0 {
		e.probeTimeout = d
	}
}

// SetOpenDesignBlockChecker installs a shared-state check used by a hub's own
// edge so a block on this edge's own provider account observed on another hub
// is honoured locally too. The check receives the provider name and must not
// apply another account's block to this edge.
func (e *Edge) SetOpenDesignBlockChecker(check func(provider string) (bool, time.Time)) {
	if e != nil {
		e.openDesignBlockChecker = check
	}
}

// SetOpenDesignBlockReporter installs a callback invoked after an OpenDesign
// window-exhaustion block is observed, with the detection time. The callback
// must not receive or log credentials.
func (e *Edge) SetOpenDesignBlockReporter(report func(provider string, at time.Time)) {
	if e != nil {
		e.openDesignBlockReporter = report
	}
}

// SetOpenDesignBlockDeadlineReporter installs a callback invoked after an
// OpenDesign window-exhaustion block is observed, with the detection time and
// effective block deadline. The callback must not receive or log credentials.
func (e *Edge) SetOpenDesignBlockDeadlineReporter(report func(provider string, at, until time.Time)) {
	if e != nil {
		e.openDesignBlockDeadlineReporter = report
	}
}

// HasProvidersList reports whether this process reports an explicit provider
// account (a providers[] list, or a legacy single provider that carries an
// explicit name as loaded configs do). A minimal legacy edge with no provider
// name stays one node-level placement account on hubs.
func (e *Edge) HasProvidersList() bool {
	if e == nil || e.cfg == nil {
		return false
	}
	return len(e.cfg.Providers) > 0 || e.cfg.Provider.HasExplicitName()
}

// StatusProviders returns the additive providers[] list for /status. A minimal
// legacy single-provider node with no explicit provider name emits no list so
// hubs keep it as one node-level placement account.
func (e *Edge) StatusProviders() []status.ProviderStatus {
	if e == nil || !e.HasProvidersList() {
		return nil
	}
	return e.ProviderStatuses()
}

func (e *Edge) openDesignBlockDuration() time.Duration {
	if e != nil && e.openDesignBlock > 0 {
		return e.openDesignBlock
	}
	return DefaultOpenDesignBlock
}

func (e *Edge) probeTimeoutValue() time.Duration {
	if e != nil && e.probeTimeout > 0 {
		return e.probeTimeout
	}
	return DefaultOpenDesignProbeTimeout
}

func (e *Edge) servedByProviderID(provider string) string {
	id := e.cfg.ID
	if id == "" {
		id = e.cfg.KeyID
	}
	return id + "/" + provider
}

// markOpenDesignBlocked records a window-exhaustion block from detection and
// tells the configured reporters promptly. The optional blockDur overrides the
// configured default for this event (for example an upstream Retry-After). The
// caller has already observed an explicit window-exhaustion signal.
func (e *Edge) markOpenDesignBlocked(p *providerRuntime, now time.Time, blockDur ...time.Duration) time.Time {
	dur := e.openDesignBlockDuration()
	if len(blockDur) > 0 && blockDur[0] > 0 {
		dur = blockDur[0]
	}
	if dur <= 0 {
		dur = DefaultOpenDesignBlock
	}
	until := now.Add(dur)
	e.provMu.Lock()
	if p.odBlocked {
		if now.Before(p.odLastBlockedAt) {
			// A delayed older limit must not shorten the active block or move
			// its detection time backwards.
			until = p.odBlockedUntil
			last := p.odLastBlockedAt
			next := p.odNextProbeAt
			e.provMu.Unlock()
			log.Printf("provider: open-design block event ignored reason=stale detected_at=%s last_blocked_at=%s blocked_until=%s next_probe_at=%s",
				now.UTC().Format(time.RFC3339), last.UTC().Format(time.RFC3339),
				until.UTC().Format(time.RFC3339), next.UTC().Format(time.RFC3339))
			return until
		}
		if until.Before(p.odBlockedUntil) {
			until = p.odBlockedUntil
		}
		if p.odNextProbeAt.After(until) {
			until = p.odNextProbeAt
		}
	}
	p.odBlocked = true
	p.odBlockedUntil = until
	p.odNextProbeAt = until
	p.odLastBlockedAt = now
	p.odBlockGen++
	e.provMu.Unlock()
	log.Printf("provider: open-design blocked reason=rate_limited block=%s blocked_until=%s next_probe_at=%s",
		dur.Round(time.Second), until.UTC().Format(time.RFC3339), until.UTC().Format(time.RFC3339))
	if e.openDesignBlockDeadlineReporter != nil {
		e.openDesignBlockDeadlineReporter(p.cfg.Name, now, until)
	}
	if e.openDesignBlockReporter != nil {
		e.openDesignBlockReporter(p.cfg.Name, now)
	}
	return until
}

// ProbeProvider performs exactly one minimal OpenAI-compatible chat completion
// against the named provider using that provider's own base URL, path prefix,
// model, auth header, extra headers and key file. It does not read or update
// client session stickiness or affinity. Only OpenDesign is supported.
func (e *Edge) ProbeProvider(ctx context.Context, provider string) ProbeResult {
	res := ProbeResult{Provider: provider}
	if e == nil || e.cfg == nil {
		res.Error = "unsupported_provider"
		return res
	}
	if provider != OpenDesignProviderName {
		res.Error = "unsupported_provider"
		res.At = e.nowTime()
		return res
	}
	e.provMu.Lock()
	p, _ := e.providerByNameLocked(provider)
	var probeGen uint64
	if p != nil {
		probeGen = p.odBlockGen
	}
	e.provMu.Unlock()
	if p == nil || p.cfg.Name != OpenDesignProviderName {
		res.Error = "unsupported_provider"
		res.At = e.nowTime()
		return res
	}

	payload := map[string]any{
		"model":      p.cfg.Model,
		"messages":   []map[string]string{{"role": "user", "content": "ping"}},
		"max_tokens": 1,
		"stream":     false,
	}
	if p.cfg.Model == "" {
		delete(payload, "model")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		res.At = e.nowTime()
		res.Error = "encode"
		e.applyProbeResult(provider, probeGen, res)
		return res
	}
	target := strings.TrimRight(p.cfg.BaseURL, "/") + p.cfg.PathPrefix + "/v1/chat/completions"
	probeCtx, cancel := context.WithTimeout(ctx, e.probeTimeoutValue())
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodPost, target, strings.NewReader(string(body)))
	if err != nil {
		res.At = e.nowTime()
		res.Error = "transport"
		e.applyProbeResult(provider, probeGen, res)
		return res
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if p.cfg.AuthHeader != "" {
		req.Header.Set(p.cfg.AuthHeader, p.cfg.AuthValue(p.key))
	}
	for k, v := range p.cfg.ExtraHeaders {
		req.Header.Set(k, v)
	}
	if p.cfg.SessionHeader != "" {
		req.Header.Set(p.cfg.SessionHeader, ephemeralProbeSession())
	}
	resp, err := e.client.Do(req)
	if err != nil {
		res.At = e.nowTime()
		res.Error = probeErrorReason(probeCtx, err)
		e.applyProbeResult(provider, probeGen, res)
		return res
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	res.At = e.nowTime()
	res.StatusCode = resp.StatusCode
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		res.OK = true
	} else {
		res.Error = fmt.Sprintf("http_%d", resp.StatusCode)
	}
	e.applyProbeResult(provider, probeGen, res)
	return res
}

func probeErrorReason(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return "timeout"
	}
	return "transport"
}

func ephemeralProbeSession() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return "fluffle-probe-" + hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("fluffle-probe-%d", time.Now().UnixNano())
}

// applyProbeResult records one completed probe on the provider's local block
// state. A result from an older block generation is discarded so a stale 2xx
// cannot clear a newer 429 block. A current 2xx clears the block and records
// recovery; any failure keeps the block and schedules the next probe one block
// interval after completion.
func (e *Edge) applyProbeResult(provider string, probeGen uint64, res ProbeResult) {
	now := e.nowTime()
	if !res.At.IsZero() {
		now = res.At
	}
	dur := e.openDesignBlockDuration()
	e.provMu.Lock()
	p, _ := e.providerByNameLocked(provider)
	if p == nil {
		e.provMu.Unlock()
		return
	}
	if p.odBlockGen != probeGen {
		gen := p.odBlockGen
		blockedUntil := p.odBlockedUntil
		next := p.odNextProbeAt
		e.provMu.Unlock()
		log.Printf("provider: open-design probe result=stale status=%d claimed_gen=%d gen=%d blocked_until=%s next_probe_at=%s",
			res.StatusCode, probeGen, gen,
			blockedUntil.UTC().Format(time.RFC3339), next.UTC().Format(time.RFC3339))
		return
	}
	p.odBlockGen++
	p.odProbeAttempts++
	p.odLastProbeAt = now
	p.odLastProbeResult = "failed"
	p.odLastProbeError = res.Error
	if res.OK {
		p.odLastProbeResult = "success"
		p.odLastProbeError = ""
		p.odBlocked = false
		p.odBlockedUntil = time.Time{}
		p.odNextProbeAt = time.Time{}
		p.odRecoveredAt = now
		// A probe 2xx overrides the earlier rate-limit cooldown, even if the
		// original 429 carried a longer Retry-After.
		p.cooldownUntil = time.Time{}
		if p.lastUnavailableReason == reasonOpenDesignBlocked || p.lastUnavailableReason == reasonRateLimited {
			p.lastUnavailableReason = ""
		}
	} else {
		p.odBlocked = true
		p.odBlockedUntil = now.Add(dur)
		p.odNextProbeAt = p.odBlockedUntil
	}
	attempts := p.odProbeAttempts
	next := p.odNextProbeAt
	e.provMu.Unlock()
	if res.OK {
		log.Printf("provider: open-design probe result=success status=%d attempts=%d recovered_at=%s",
			res.StatusCode, attempts, now.UTC().Format(time.RFC3339))
	} else {
		log.Printf("provider: open-design probe result=failed detail=%s status=%d attempts=%d next_probe_at=%s",
			res.Error, res.StatusCode, attempts, next.UTC().Format(time.RFC3339))
	}
}

// OpenDesignStatus returns this node's local OpenDesign block and probe state
// for /status, or nil when no OpenDesign provider is configured.
func (e *Edge) OpenDesignStatus() *status.OpenDesignStatus {
	if e == nil {
		return nil
	}
	now := e.nowTime()
	e.provMu.Lock()
	defer e.provMu.Unlock()
	p, _ := e.providerByNameLocked(OpenDesignProviderName)
	if p == nil {
		return nil
	}
	blocked := p.odBlocked
	blockedUntil := p.odBlockedUntil
	if !blocked && e.openDesignBlockChecker != nil {
		if b, u := e.openDesignBlockChecker(p.cfg.Name); b {
			blocked = true
			blockedUntil = u
		}
	}
	name := e.cfg.ID
	if name == "" {
		name = e.cfg.KeyID
	}
	account := status.OpenDesignAccountStatus{
		Account:         name + "/" + OpenDesignProviderName,
		Blocked:         blocked,
		LastProbeResult: p.odLastProbeResult,
		LastProbeError:  p.odLastProbeError,
		ProbeAttempts:   p.odProbeAttempts,
	}
	if blocked && !blockedUntil.IsZero() {
		account.BlockedUntil = blockedUntil.UTC().Format(time.RFC3339)
	}
	if next := p.odNextProbeAt; !next.IsZero() {
		account.NextProbeAt = next.UTC().Format(time.RFC3339)
	} else if blocked && !blockedUntil.IsZero() {
		account.NextProbeAt = blockedUntil.UTC().Format(time.RFC3339)
	}
	if !p.odLastProbeAt.IsZero() {
		account.LastProbeAt = p.odLastProbeAt.UTC().Format(time.RFC3339)
	}
	if !p.odRecoveredAt.IsZero() {
		account.RecoveredAt = p.odRecoveredAt.UTC().Format(time.RFC3339)
	}
	if !p.odLastBlockedAt.IsZero() {
		account.LastBlockedAt = p.odLastBlockedAt.UTC().Format(time.RFC3339)
	}
	account.Revision = 1
	if blocked {
		account.UpdatedAt = now.UTC().Format(time.RFC3339)
	}
	out := &status.OpenDesignStatus{Blocked: blocked, Accounts: []status.OpenDesignAccountStatus{account}}
	if blocked {
		out.BlockedUntil = account.BlockedUntil
		out.NextProbeAt = account.NextProbeAt
	}
	return out
}

type providerProbeRequest struct {
	Provider string `json:"provider"`
	Account  string `json:"account,omitempty"`
}

type providerProbeReply struct {
	Probe      bool      `json:"probe"`
	Provider   string    `json:"provider,omitempty"`
	OK         bool      `json:"ok"`
	StatusCode int       `json:"statusCode,omitempty"`
	Error      string    `json:"error,omitempty"`
	At         time.Time `json:"at,omitempty"`
}

// WrapProviderControlStatus wraps a node's /status handler with the internal
// hub-to-node probe control endpoint. It is reachable only over an
// authenticated tunnel (?provider_probe=1), so a local client or an older hub
// still sees the normal status response; an older node also returns its normal
// status body without the probe marker and the hub degrades gracefully.
func WrapProviderControlStatus(next http.Handler, e *Edge) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if next == nil {
			next = http.NotFoundHandler()
		}
		if r.Method == http.MethodPost && r.URL.Query().Get("provider_probe") == "1" && tunnel.Relayed(r.Context()) {
			var req providerProbeRequest
			if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil {
				http.Error(w, "bad probe control request", http.StatusBadRequest)
				return
			}
			res := e.ProbeProvider(r.Context(), req.Provider)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(providerProbeReply{
				Probe:      true,
				Provider:   res.Provider,
				OK:         res.OK,
				StatusCode: res.StatusCode,
				Error:      res.Error,
				At:         res.At,
			})
			return
		}
		next.ServeHTTP(w, r)
	})
}
