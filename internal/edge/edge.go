// Package edge is the local endpoint an OpenAI-compatible client talks to.
//
// It forwards every request to the configured upstream with this node's own
// credential. A session that started on this node keeps the id the client gave
// it; a session relayed here from another node gets an id derived for this key,
// so two accounts never share one. It never buffers a streaming response, and
// it reports each request's usage as it finishes.
package edge

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/clientidentity"
	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/egress"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/netdial"
	"github.com/saltyduckegg/fluffled-go/internal/session"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

const tailLimit = 256 * 1024

// DefaultEgressRetryWindow is how long one request keeps trying the same
// account after a pre-connect upstream failure, before the edge reports the
// failure as not served and lets the relay move the session. A retry is safe
// only before the request is written: no byte has reached the upstream yet, so
// a retry cannot duplicate it and the same account still has not seen it.
const DefaultEgressRetryWindow = 45 * time.Second

// Egress retry backoff: the wait after the first failed attempt, doubled per
// attempt up to the cap. A short blip is retried quickly, while a path that
// stays down for the whole window is not hammered.
const (
	egressRetryFirstDelay = 500 * time.Millisecond
	egressRetryMaxDelay   = 5 * time.Second
)

// HeaderMoved marks a request whose session the router moved off the account
// that was serving it because that account ran low. A manual model switch never
// carries it, so that kind of arrival keeps its full prefix.
const HeaderMoved = "X-Fluffle-Moved"

// HeaderDirectSwitch marks a request that left one account for another because
// of a rate or allowance limit: a burst or plan-spent 429, an OpenDesign
// five-hour block, or a weekly-full window. The new account receives the
// conversation as it stands (a cached summary when one exists, otherwise the
// original body) instead of a new summary. HeaderMoved travels with it so an
// older hub, which does not read this marker, keeps its old summarize-on-move
// behavior.
const HeaderDirectSwitch = "X-Fluffle-Direct-Switch"

// LegacyHeaderMoved is the pre-rename move marker. It is still read and written
// while older nodes are connected; remove it once every node runs this build.
const LegacyHeaderMoved = "X-Trinity-Moved"

// LegacyHeaderForwarded is the pre-rename relay marker. A hub still writes it
// to an old peer; a new node no longer needs to read it because every relayed
// request already carries the tunnel mark.
const LegacyHeaderForwarded = "X-Trinity-Forwarded"

// HeaderWantServedBy asks a relay to report which node served the request.
// An old hub ignores it, so the caller falls back to naming the gateway.
const HeaderWantServedBy = "X-Fluffle-Want-Served-By"

// HeaderServedBy names the node that actually served a relayed request. It is
// written by the serving node, passed back through the hub, and removed before
// the response reaches the client.
const HeaderServedBy = "X-Fluffle-Served-By"

// HeaderWantPlacement asks the owner hub to report the placement it makes. An
// old hub ignores it, so the entry node falls back to the hop line alone.
const HeaderWantPlacement = "X-Fluffle-Want-Placement"

// HeaderPlacement carries the owner hub's placement result back to the entry
// node. It is removed before the response reaches the client.
const HeaderPlacement = "X-Fluffle-Placement"

// HeaderServeLocal tells the entry node that the hub's weighted draw picked
// the entry node itself: it must serve the request with its own key instead of
// the hub relaying it back.
const HeaderServeLocal = "X-Fluffle-Serve-Local"

// HeaderOwner names the hub that owns a session. A hub only serves a request
// whose owner is itself; the peer-hub egress path is the exception.
const HeaderOwner = "X-Fluffle-Owner"

// HeaderEpoch carries "<boot>-<counter>", the owner-change counter of a
// session. A lower counter from the same boot is stale.
const HeaderEpoch = "X-Fluffle-Epoch"

// HeaderHome names the hub the session started on, or the previous owner
// after a failover.
const HeaderHome = "X-Fluffle-Home"

// HeaderHop counts hub-to-hub hops. A hub peer egress carries 1; 2 or more is
// refused. A node never sets it.
const HeaderHop = "X-Fluffle-Hop"

// HeaderFrom names the hub that sent a hub-peer egress request.
const HeaderFrom = "X-Fluffle-From"

// HeaderNewConversation marks a conversation that has never been served or sent
// under this affinity, so a session-level re-placement does not summarize it.
const HeaderNewConversation = "X-Fluffle-New-Conversation"

// HeaderCompactionUnavailable marks a refusal that is final for this request:
// the conversation is already moved and there is no safe summary to send to
// another account. A router must not retry it as a move on another hub.
const HeaderCompactionUnavailable = "X-Fluffle-Compaction-Unavailable"

// HeaderPoolFull marks a hub's own "every node is out of headroom" 429. A node
// passes it through instead of retrying it as a moved account failure.
const HeaderPoolFull = "X-Fluffle-Pool-Full"

// HeaderNotServed marks a hub refusal issued before it routed the request
// (wrong owner or draining). The request was written but no account saw it.
const HeaderNotServed = "X-Fluffle-Not-Served"

// HeaderEgressFailed marks a local pre-connect upstream transport failure: the
// request was never written, so another hub may retry it. It is written only on
// a relayed response and stripped before a client sees it.
const HeaderEgressFailed = "X-Fluffle-Egress-Failed"

// HeaderProviderHint names the configured provider a node or hub must serve
// for this request instead of running its local priority chain. It is internal
// only: clients cannot set it, and it is stripped before reaching an upstream.
const HeaderProviderHint = "X-Fluffle-Provider-Hint"

// localProviderHinter is implemented by a Forwarder that remembers the
// provider account of a locally served conversation, so a later local turn
// keeps the hub-selected provider hint.
type localProviderHinter interface {
	LocalProviderHint(affinity, conversation string, subagent bool) string
}

// localProviderBlockClearer is implemented by a Forwarder that tracks a local
// provider account's block until the provider has actually served again.
type localProviderBlockClearer interface {
	ClearLocalProviderBlock(provider string)
}

// localProviderRecorder is implemented by a Forwarder that records which
// provider actually served a locally handled provider-account conversation, so
// later turns and local blocks resolve the canonical account id.
type localProviderRecorder interface {
	RecordLocalProvider(affinity, conversation string, subagent bool, provider string)
}

// Moved reports whether h carries the move marker, current or legacy.
func Moved(h http.Header) bool {
	return h.Get(HeaderMoved) == "1" || h.Get(LegacyHeaderMoved) == "1"
}

// SetMoved marks h as a quota move. Both names are set so a node on the old
// build understands it during a rolling upgrade.
func SetMoved(h http.Header) {
	h.Set(HeaderMoved, "1")
	h.Set(LegacyHeaderMoved, "1")
}

// DirectSwitch reports whether h carries the direct-switch marker.
func DirectSwitch(h http.Header) bool {
	return h.Get(HeaderDirectSwitch) == "1"
}

// SetDirectSwitch marks h as a rate-limit switch whose conversation keeps its
// current representation. HeaderMoved is set too, so an older hub that ignores
// the new marker summarizes exactly as it did before.
func SetDirectSwitch(h http.Header) {
	SetMoved(h)
	h.Set(HeaderDirectSwitch, "1")
}

// Conversation is the id that names one conversation. An OpenCode client sends
// the affinity id in the configured session header, and a subagent shares it
// with its parent; the true session id is X-Opencode-Session-Id. Account
// placement keeps the affinity, but summaries and context-drop detection must
// use the conversation, or a subagent's short prompt looks like a compaction
// of its parent.
func Conversation(h http.Header, sessionHeader string) string {
	if id := h.Get("X-Opencode-Session-Id"); id != "" {
		return id
	}
	if sessionHeader == "" {
		return ""
	}
	return h.Get(sessionHeader)
}

// Subagent reports whether a request belongs to a subagent conversation rather
// than the main conversation of its affinity. OpenCode sends the parent's
// session id in X-Opencode-Parent-Session-Id for a child; the child has its own
// true session id, so it may be placed on a different node or hub without
// giving the parent's prefix to that account.
func Subagent(h http.Header) bool {
	parent := h.Get("X-Opencode-Parent-Session-Id")
	if parent == "" {
		parent = h.Get("X-Parent-Session-Id")
	}
	id := h.Get("X-Opencode-Session-Id")
	return parent != "" && id != "" && parent != id
}

// Forwarder moves a session to another node.

type Forwarder interface {
	// Target is where the session belongs; "" means here. affinity is the
	// account key that a session and its subagents share; conversation is the
	// one conversation being placed. tokens is accepted for compatibility and
	// ignored: a client-side compaction no longer moves a session. subagent is
	// true for a child conversation, which gets its own placement so it need
	// not follow the parent's moves. moved reports that an existing
	// conversation is being moved off the account that served it. blocked
	// reports that an existing conversation cannot continue on any account this
	// node can reach; the edge must refuse it rather than serve the raw prefix
	// with the local key.
	Target(affinity, conversation string, tokens int, subagent bool) (peer string, moved bool, blocked bool)
	// Failover is called after a 429 that is not the burst limiter: the plan is
	// spent, so the conversation may move.
	Failover(ctx context.Context, session, conversation string, subagent bool) string
	// Forward sends the request to a peer.
	Forward(w http.ResponseWriter, r *http.Request, body []byte, peer string) bool
}

type Edge struct {
	cfg      *config.Config
	key      string
	salt     []byte
	client   *http.Client
	identity *clientidentity.Resolver
	// egress tracks this process's outbound upstream health. A nil tracker
	// treats the path as healthy, so tests and older wiring keep working.
	egress *egress.Tracker
	// OnReport is called once per request that reported its usage.
	OnReport func(meter.Report)
	// retryWindow bounds how long one request retries the same account after a
	// pre-connect egress failure. Zero uses DefaultEgressRetryWindow.
	retryWindow time.Duration
	// retryBackoff is the first wait between retries. Zero uses
	// egressRetryFirstDelay.
	retryBackoff time.Duration
	// Fwd, when set, decides whether this session runs elsewhere and moves it.
	// Set it through SetForwarder: a node replaces it whenever it rejoins its hub.
	Fwd   Forwarder
	fwdMu sync.RWMutex
	// providers is the configured provider chain in priority order. A legacy
	// edge built directly in a test (without New) falls back to cfg.Provider.
	providers []*providerRuntime
	provMu    sync.Mutex
	// provSessions maps a session/conversation key to its sticky provider.
	provSessions         map[string]*providerSession
	provSessionOrder     []string
	activeProvider       string
	activeFallbackReason string
	// now is injectable for tests; nil uses time.Now.
	now func() time.Time
	// openDesignBlock is the default OpenDesign window-exhaustion block and
	// failed-probe reschedule interval. Zero uses five hours.
	openDesignBlock time.Duration
	// probeTimeout bounds one minimal OpenDesign probe request. Zero uses
	// DefaultProbeTimeout.
	probeTimeout time.Duration
	// openDesignBlockChecker, when set, lets a hub apply its shared OpenDesign
	// block state for this edge's own provider account to its local edge.
	openDesignBlockChecker func(provider string) (bool, time.Time)
	// openDesignBlockReporter, when set, is called after an OpenDesign block is
	// established so tests and older wiring can observe the detection time.
	openDesignBlockReporter func(provider string, at time.Time)
	// openDesignBlockDeadlineReporter, when set, receives the effective block
	// deadline so shared hub state follows an upstream Retry-After/retryAt.
	openDesignBlockDeadlineReporter func(provider string, at, until time.Time)
}

// SetForwarder swaps the router, or clears it while the tunnel is down so
// requests are served locally instead of failing.
func (e *Edge) SetForwarder(f Forwarder) {
	e.fwdMu.Lock()
	e.Fwd = f
	e.fwdMu.Unlock()
}

func (e *Edge) forwarder() Forwarder {
	e.fwdMu.RLock()
	defer e.fwdMu.RUnlock()
	return e.Fwd
}

// SessionHeader is the node's routing/affinity header: the first configured
// provider's session_header in multi-provider mode, or the legacy provider's.
func (e *Edge) SessionHeader() string {
	return e.primaryProviderConfig().SessionHeader
}

// ID names this process in status, pool and relay identity fields.
func (e *Edge) ID() string { return e.cfg.ID }

// KeyID names this process's credential.
func (e *Edge) KeyID() string { return e.cfg.KeyID }

// AccountFingerprint identifies the credential and configured upstream route on
// an authenticated tunnel, without sending the credential, headers or salt.
func (e *Edge) AccountFingerprint() string {
	if e == nil || e.key == "" {
		return ""
	}
	type fingerprintProvider struct {
		BaseURL, PathPrefix, SessionHeader, KeyID, AuthHeader, AuthScheme, Key string
		ExtraHeaders                                                           map[string]string
	}
	fieldsOf := func(p config.Provider, key string) fingerprintProvider {
		// HTTP header names are case-insensitive. The JSON encoder sorts map
		// keys and frames the names and values, so equivalent configurations
		// match.
		extra := make(map[string]string, len(p.ExtraHeaders))
		for name, value := range p.ExtraHeaders {
			extra[strings.ToLower(name)] = value
		}
		return fingerprintProvider{
			BaseURL:       strings.TrimRight(p.BaseURL, "/"),
			PathPrefix:    p.PathPrefix,
			SessionHeader: strings.ToLower(p.SessionHeader),
			KeyID:         e.cfg.KeyID,
			AuthHeader:    strings.ToLower(p.AuthHeader),
			AuthScheme:    p.AuthScheme,
			Key:           key,
			ExtraHeaders:  extra,
		}
	}
	mac := hmac.New(sha256.New, e.salt)
	_, _ = io.WriteString(mac, "fluffle placement account v2\x00")
	if len(e.providers) > 1 {
		list := make([]fingerprintProvider, 0, len(e.providers))
		for _, p := range e.providers {
			list = append(list, fieldsOf(p.cfg, p.key))
		}
		_ = json.NewEncoder(mac).Encode(list)
	} else {
		p := e.primaryProviderConfig()
		key := e.key
		if len(e.providers) == 1 {
			key = e.providers[0].key
		}
		_ = json.NewEncoder(mac).Encode(fieldsOf(p, key))
	}
	return hex.EncodeToString(mac.Sum(nil))
}

// SetEgress installs the shared outbound health tracker. A nil tracker keeps
// the path healthy, which is what tests and single-purpose edges use.
func (e *Edge) SetEgress(t *egress.Tracker) { e.egress = t }

// SetHTTPClient replaces the upstream transport. Tests use it to inject
// transport failures without opening or closing sockets.
func (e *Edge) SetHTTPClient(c *http.Client) { e.client = c }

func New(cfg *config.Config, key string) (*Edge, error) {
	salt, err := session.ParseSalt(cfg.SessionSalt)
	if err != nil {
		return nil, err
	}
	providers, err := buildProviders(cfg, key)
	if err != nil {
		return nil, err
	}
	if len(providers) > 0 && providers[0].key != "" {
		key = providers[0].key
	}
	return &Edge{
		cfg:          cfg,
		key:          key,
		salt:         salt,
		providers:    providers,
		provSessions: map[string]*providerSession{},
		identity:     clientidentity.New(cfg.ClientIdentity, clientidentity.Deps{}),
		client: &http.Client{
			Transport: func() *http.Transport {
				tr := netdial.Transport(http.ProxyFromEnvironment)
				// The edge has always spoken HTTP/1.1 upstream.
				tr.ForceAttemptHTTP2 = false
				tr.MaxIdleConnsPerHost = 32
				return tr
			}(),
		},
		retryWindow:     DefaultEgressRetryWindow,
		retryBackoff:    egressRetryFirstDelay,
		openDesignBlock: cfg.OpenDesignBlockDuration(),
		probeTimeout:    cfg.OpenDesignProbeTimeoutDuration(),
	}, nil
}

// StartClientIdentity starts the background version refresh, when one is
// needed. It does not block.
func (e *Edge) StartClientIdentity(ctx context.Context) {
	if e != nil && e.identity != nil {
		e.identity.Start(ctx)
	}
}

// ApplyClientIdentity rewrites the identity headers on h. Other packages that
// relay traffic use it before sending a request to another node.
func (e *Edge) ApplyClientIdentity(h http.Header) {
	if e != nil && e.identity != nil {
		e.identity.Apply(h)
	}
}

func (e *Edge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
		return
	}

	start := time.Now()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// Work on plain JSON internally so routing, context-drop detection and the
	// hub's summary all see the request, whatever the client sent. A body that
	// cannot be decoded is passed through untouched instead of failing.
	body = DecodeRequestBody(r.Header, body)
	// The top-level model selects this request's placement strategy. It is
	// read from the body itself, so no client-supplied header can steer it.
	strategy := ModelStrategyFromBody(body)

	// Only traffic relayed from another node is re-identified. A session this
	// node started keeps the id the client sent. The tunnel mark is
	// authoritative: every relayed request arrives over a tunnel, so a
	// client-supplied legacy marker must not be trusted.
	forwarded := tunnel.Relayed(r.Context())
	if !forwarded {
		// Internal markers are ours. A client that sends one is stripped here,
		// before it can influence routing or reach another node.
		stripForgedInternal(r.Header)
	}
	wantServedBy := r.Header.Get(HeaderWantServedBy) == "1"
	servedByID := ""
	if wantServedBy {
		servedByID = e.cfg.ID
		if servedByID == "" {
			servedByID = e.cfg.KeyID
		}
	}
	sessionHeader := e.SessionHeader()
	sid := ""
	if sessionHeader != "" {
		sid = r.Header.Get(sessionHeader)
	}
	conversation := Conversation(r.Header, sessionHeader)
	var fwd Forwarder
	if !forwarded && (sid != "" || conversation != "") {
		fwd = e.forwarder()
	}

	// Present this node's identity before any forwarding decision, so the
	// original client's values never leave this process, even inside the
	// node-to-hub tunnel. The final upstream copy is rewritten again below.
	e.ApplyClientIdentity(r.Header)

	// A session that already lives elsewhere goes there, before anything else.
	// Without an identity, only the entry account can serve the request.
	subagent := Subagent(r.Header)
	if fwd != nil {
		peer, moved, blocked := fwd.Target(sid, conversation, len(body)/4, subagent)
		if blocked {
			// The session's previous account is unreachable and this node
			// cannot summarize, so the raw prefix must not be served here.
			http.Error(w, "session account is unavailable", http.StatusServiceUnavailable)
			return
		}
		if peer != "" {
			if moved {
				SetMoved(r.Header)
			}
			if fwd.Forward(w, r, body, peer) {
				return
			}
		}
	}

	// A relayed request must not carry the originating client's ids to this
	// account: derive every session, affinity and parent header for this key.
	// A session this node started keeps what its client sent.
	if forwarded {
		e.rewriteSessionHeaders(r.Header)
	}
	// A hub-selected provider account asks this node to serve exactly that
	// provider. The router sets it on a serve-local answer, and a hub sets it
	// on a relayed request; a client-forged value was stripped above. Later
	// turns of a locally served provider account carry the same hint from the
	// router record so compaction does not switch providers.
	forcedHint := r.Header.Get(HeaderProviderHint)
	if forcedHint == "" && !forwarded && fwd != nil {
		if hinter, ok := fwd.(localProviderHinter); ok {
			forcedHint = hinter.LocalProviderHint(sid, conversation, subagent)
		}
	}

	sessionKey := providerSessionKey(sid, conversation)
	tokens := len(body) / 4
	coldPoint, _ := e.isColdPoint(sessionKey, conversation, tokens)
	tried := map[string]bool{}
	egressAttemptFailed := false
	// Set only when this request actually saw an OpenDesign window-exhaustion
	// response and therefore started the local/hub block. An OpenDesign 402 or
	// short-term 429 sets a cooldown without blocking the hub placement, so its
	// fallback must still record the provider that served the session.
	od429Blocked := false
	var pending *pending429
	defer func() {
		if pending != nil {
			pending.close()
		}
	}()
	maxAttempts := len(e.providers)
	if maxAttempts == 0 {
		maxAttempts = 1
	}

	for attempt := 0; attempt < maxAttempts; attempt++ {
		cold := attempt == 0 && coldPoint
		hint := ""
		if attempt == 0 {
			hint = forcedHint
		}
		p, info := e.selectProvider(sessionKey, conversation, tokens, cold, tried, strategy, hint)
		if p == nil {
			if pending != nil {
				if egressAttemptFailed && e.egress != nil {
					e.egress.Failure()
				}
				prev := pending
				pending = nil
				e.finish429(w, r, body, wantServedBy, servedByID, sid, conversation, subagent, fwd, captureLast429(prev.p, prev.resp, prev.cancel))
				return
			}
			if egressAttemptFailed {
				if e.egress != nil {
					e.egress.Failure()
				}
				e.writeEgressFailure(w, forwarded)
				return
			}
			_ = info
			e.writeNoProvider(w, forwarded, info.unavailable)
			return
		}
		// When the process-wide egress tracker is cooling, allow exactly one
		// half-open probe on the first provider of this request. A success
		// clears the cooldown; a failure reports the egress failure immediately
		// so the relay can move the session without hammering other providers.
		halfOpen := e.egress != nil && !e.egress.ServeLocal() && len(tried) == 0
		tried[p.cfg.Name] = true

		req, outBody, err := e.buildProviderRequest(r, body, p, forwarded, sid, conversation, sessionHeader)
		if err != nil {
			http.Error(w, "invalid upstream request", http.StatusBadGateway)
			return
		}

		// A cooldown means this account's upstream path just failed repeatedly.
		// Refuse before dialing once the request's half-open probe is spent; the
		// response stays readable and, when relayed, tells the caller another
		// hub may retry.
		if e.egress != nil && !e.egress.ServeLocal() && !halfOpen {
			if pending != nil {
				prev := pending
				pending = nil
				e.finish429(w, r, body, wantServedBy, servedByID, sid, conversation, subagent, fwd, captureLast429(prev.p, prev.resp, prev.cancel))
				return
			}
			log.Printf("upstream: egress cooling down; not dialing")
			e.writeEgressFailure(w, forwarded)
			return
		}

		// A pre-connect egress failure left the upstream untouched, so retrying
		// the same account cannot duplicate the request and avoids a summary and
		// a move to another account. Keep trying until the retry window ends;
		// only then report the failure as not served so the relay can move the
		// session. A half-open probe uses a single attempt so a dead path is
		// not retried for the full window on every request.
		window := e.retryWindowValue()
		if halfOpen {
			window = 0
		}
		attemptCtx, cancelAttempt := context.WithCancel(r.Context())
		defer cancelAttempt()
		resp, wroteRequest, attempts, err := e.doUpstream(attemptCtx, req, outBody, window)
		if err != nil {
			cancelAttempt()
			log.Printf("upstream: %v", err)
			// A caller that went away (client abort, tunnel close) says nothing
			// about the upstream path: it is not a dial/DNS/TLS failure of this
			// account, so it must neither count toward the cooldown nor be
			// marked retryable.
			if req.Context().Err() != nil {
				http.Error(w, "upstream request failed", http.StatusBadGateway)
				return
			}
			// Only a failure before the write attempt counts toward the egress
			// cooldown. A post-write failure may have reached the upstream and
			// is not a health signal about the path.
			if retryableEgress(wroteRequest) {
				if attempts > 1 {
					log.Printf("upstream: same-account retry gave up after %d attempts", attempts)
				}
				e.markProviderError(p, reasonEgressFailed, err.Error())
				egressAttemptFailed = true
				continue
			}
			http.Error(w, "upstream request failed", http.StatusBadGateway)
			return
		}
		// Any response, including a 5xx or a 429, proves the provider was
		// reached.
		if e.egress != nil {
			e.egress.Success()
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			if p.cfg.Name == OpenDesignProviderName {
				now := e.nowTime()
				retryRaw := resp.Header.Get("Retry-After")
				retryWait, retryOK := parseRetryAfter(retryRaw, now)
				cooldownWait := retryWait
				if !retryOK {
					cooldownWait = p.cooldown()
				}
				// Record the cooldown before touching the body so the provider is
				// immediately skipped by the next selection.
				cooldownUntil := e.recordCooldownAt(p, cooldownWait, now, "rate_limited", "rate limited (HTTP 429)")
				if e.anyOtherProviderUsable(tried) {
					// Classify from a bounded, time-limited prefix so a large or
					// stalled body cannot delay the retry; the peeked raw prefix is
					// kept in front of the body for any later pass-through, and a
					// gzip-compressed body is decoded for classification and logs.
					bodyPrefix := peekResponseBody(resp, openDesignLimitBodyCap, openDesignBodyPeekLimit, cancelAttempt)
					inspectBody := plainLimitBody(bodyPrefix, resp.Header)
					decision := classifyOpenDesignLimit(resp.StatusCode, inspectBody, now)
					if decision.Window {
						blockWait, _ := resolveOpenDesignBlockWait(retryWait, retryOK, decision.RetryAt, now, e.openDesignBlockDuration())
						blockUntil := e.markOpenDesignBlocked(p, now, blockWait)
						od429Blocked = true
						e.logOpenDesignLimit(p, resp.StatusCode, resp.Header, inspectBody, decision, now, blockWait, blockUntil, cooldownWait, cooldownUntil)
					} else {
						e.logOpenDesignLimit(p, resp.StatusCode, resp.Header, inspectBody, decision, now, 0, time.Time{}, cooldownWait, cooldownUntil)
					}
					if pending != nil {
						pending.close()
					}
					pending = &pending429{p: p, resp: resp, cancel: cancelAttempt}
					continue
				}
				// This is the last usable provider: capture the body for
				// pass-through, then classify from its bounded in-memory prefix.
				if pending != nil {
					pending.close()
					pending = nil
				}
				fail := captureLast429(p, resp, cancelAttempt)
				inspectBody := plainLimitBody(fail.body, resp.Header)
				decision := classifyOpenDesignLimit(resp.StatusCode, inspectBody, now)
				if decision.Window {
					blockWait, _ := resolveOpenDesignBlockWait(retryWait, retryOK, decision.RetryAt, now, e.openDesignBlockDuration())
					blockUntil := e.markOpenDesignBlocked(p, now, blockWait)
					od429Blocked = true
					e.logOpenDesignLimit(p, resp.StatusCode, resp.Header, inspectBody, decision, now, blockWait, blockUntil, cooldownWait, cooldownUntil)
				} else {
					e.logOpenDesignLimit(p, resp.StatusCode, resp.Header, inspectBody, decision, now, 0, time.Time{}, cooldownWait, cooldownUntil)
				}
				e.finish429(w, r, body, wantServedBy, servedByID, sid, conversation, subagent, fwd, fail)
				return
			}
			e.recordRateLimit(p, resp.Header)
			// If another provider can take the buffered request, fall back now
			// without reading or draining the 429 body: a large or stalled body
			// must not delay the retry or grow edge memory.
			if e.anyOtherProviderUsable(tried) {
				if pending != nil {
					pending.close()
				}
				pending = &pending429{p: p, resp: resp, cancel: cancelAttempt}
				continue
			}
			// This is the last usable provider: pass its 429 through. Bodies
			// up to maxBuffered429Body stay in memory; larger ones spill to a
			// temporary file so truncation is known before writing headers
			// while memory stays bounded.
			if pending != nil {
				pending.close()
				pending = nil
			}
			e.finish429(w, r, body, wantServedBy, servedByID, sid, conversation, subagent, fwd, captureLast429(p, resp, cancelAttempt))
			return
		}
		windowPassThrough := false
		if resp.StatusCode == http.StatusBadRequest {
			if p.cfg.Name == OpenDesignProviderName {
				now := e.nowTime()
				bodyPrefix := peekResponseBody(resp, openDesignLimitBodyCap, openDesignBodyPeekLimit, cancelAttempt)
				inspectBody := plainLimitBody(bodyPrefix, resp.Header)
				decision := classifyOpenDesignLimit(resp.StatusCode, inspectBody, now)
				if decision.Window {
					retryRaw := resp.Header.Get("Retry-After")
					retryWait, retryOK := parseRetryAfter(retryRaw, now)
					cooldownWait := retryWait
					if !retryOK {
						cooldownWait = p.cooldown()
					}
					cooldownUntil := e.recordCooldownAt(p, cooldownWait, now, "rate_limited", "window limit (HTTP 400)")
					blockWait, _ := resolveOpenDesignBlockWait(retryWait, retryOK, decision.RetryAt, now, e.openDesignBlockDuration())
					blockUntil := e.markOpenDesignBlocked(p, now, blockWait)
					od429Blocked = true
					e.logOpenDesignLimit(p, resp.StatusCode, resp.Header, inspectBody, decision, now, blockWait, blockUntil, cooldownWait, cooldownUntil)
					if e.anyOtherProviderUsable(tried) {
						_ = resp.Body.Close()
						cancelAttempt()
						continue
					}
					// Last/only provider: pass the upstream 400 (body, headers,
					// Retry-After) through below after recording block+cooldown.
					windowPassThrough = true
				} else {
					e.logOpenDesignLimit(p, resp.StatusCode, resp.Header, inspectBody, decision, now, 0, time.Time{}, 0, time.Time{})
					// The classification peek sees only the bounded prefix, so a
					// provider invalid-request wrapper whose marker sits past it
					// would be missed. When another provider is usable, read a
					// larger bounded prefix for that check alone (same peek
					// timeout, fixed memory) instead of an unbounded read. A
					// last/only provider has no fallback to win, so its first
					// peek body stays intact and streams through complete; a
					// larger scan that itself times out falls back rather than
					// passing a truncated 400 through.
					invalidBody := inspectBody
					if e.anyOtherProviderUsable(tried) &&
						(len(bodyPrefix) >= openDesignLimitBodyCap || len(inspectBody) >= openDesignLimitBodyCap) {
						invalidPrefix, truncated := peekResponseBodyResult(resp, openDesignInvalidRequestBodyCap, openDesignBodyPeekLimit, cancelAttempt)
						if truncated {
							_ = resp.Body.Close()
							cancelAttempt()
							continue
						}
						invalidBody = plainLimitBodyWithCap(invalidPrefix, resp.Header, openDesignInvalidRequestBodyCap)
					}
					if isProviderInvalidRequest(invalidBody) {
						log.Printf("upstream: provider=%s returned invalid request status=400 body=%q",
							p.cfg.Name, e.sanitizeLimitBody(invalidBody))
						if e.anyOtherProviderUsable(tried) {
							_ = resp.Body.Close()
							cancelAttempt()
							continue
						}
					}
				}
			} else {
				// OpenDesign occasionally returns a provider-specific invalid
				// request wrapper for payloads that the next provider accepts.
				// Read the small error response so we can fail over once instead
				// of exposing a provider.invalid-request 400 to the client.
				errorBody, readErr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				resp.Body = io.NopCloser(bytes.NewReader(errorBody))
				if readErr == nil && isProviderInvalidRequest(errorBody) {
					log.Printf("upstream: provider=%s returned invalid request status=400 body=%q",
						p.cfg.Name, e.sanitizeLimitBody(errorBody))
					if e.anyOtherProviderUsable(tried) {
						continue
					}
				}
			}
		}
		quotaExhausted := resp.StatusCode == http.StatusPaymentRequired || windowPassThrough
		if resp.StatusCode == http.StatusPaymentRequired {
			// Providers use HTTP 402 for exhausted wallet balances and plans.
			// Cool the account and retry the buffered request elsewhere when
			// another provider is usable; the last provider's response is
			// passed through below.
			e.recordQuotaLimit(p, resp.Header)
			if e.anyOtherProviderUsable(tried) {
				if pending != nil {
					pending.close()
				}
				pending = &pending429{p: p, resp: resp, cancel: cancelAttempt}
				continue
			}
		}
		// A transparent retry after an OpenDesign window-exhaustion response
		// must not repin the local conversation to the fallback provider: the
		// hub-selected account is OpenDesign and is now blocked, so the next
		// turn must be handed to the hub for placement instead of serving raw
		// on another local provider.
		odBlockFallback := od429Blocked && p.cfg.Name != OpenDesignProviderName
		if pending != nil {
			pending.close()
			pending = nil
		}

		if !quotaExhausted {
			if fwd != nil {
				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					if clearer, ok := fwd.(localProviderBlockClearer); ok {
						e.provMu.Lock()
						if e.localBlockClearableLocked(p, e.nowTime()) {
							clearer.ClearLocalProviderBlock(p.cfg.Name)
						}
						e.provMu.Unlock()
					}
				}
				// Record the provider that actually served this locally
				// handled conversation. A quota fallback can use a later
				// attempt in this request; recording the first attempt would
				// pin the next turn to the provider that just failed.
				if e.HasProvidersList() && !odBlockFallback {
					if recorder, ok := fwd.(localProviderRecorder); ok {
						recorder.RecordLocalProvider(sid, conversation, subagent, p.cfg.Name)
					}
				}
			}
			e.clearProviderError(p)
		}
		defer cancelAttempt()
		defer resp.Body.Close()
		log.Printf("%s %s -> %d in %s (forwarded=%v provider=%s)", r.Method, r.URL.Path, resp.StatusCode, time.Since(start).Round(time.Millisecond), forwarded, p.cfg.Name)

		copyHeader(w.Header(), resp.Header)
		StripHopByHop(w.Header())
		stripInternal(w.Header())
		if wantServedBy {
			id := servedByID
			if forcedHint != "" {
				id = e.servedByProviderID(p.cfg.Name)
			}
			w.Header().Set(HeaderServedBy, id)
		}
		w.WriteHeader(resp.StatusCode)

		flusher, _ := w.(http.Flusher)
		tail := &ring{max: tailLimit}
		buf := make([]byte, 32*1024)
		for {
			n, rerr := resp.Body.Read(buf)
			if n > 0 {
				tail.Write(buf[:n])
				if _, werr := w.Write(buf[:n]); werr != nil {
					break
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
			if rerr != nil {
				break
			}
		}

		if e.OnReport != nil {
			if rep, ok := meter.ParseReport(tail.Bytes(), p.cfg.UsageKey); ok {
				e.OnReport(rep)
				log.Printf("usage allowance=%.8f list=%.8f in=%d out=%d cache=%d", rep.Allowance, rep.ListCost, rep.Input, rep.Output, rep.CacheRead)
			}
		}
		return
	}

	if pending != nil {
		if egressAttemptFailed && e.egress != nil {
			e.egress.Failure()
		}
		prev := pending
		pending = nil
		e.finish429(w, r, body, wantServedBy, servedByID, sid, conversation, subagent, fwd, captureLast429(prev.p, prev.resp, prev.cancel))
		return
	}
	if egressAttemptFailed {
		if e.egress != nil {
			e.egress.Failure()
		}
		e.writeEgressFailure(w, forwarded)
		return
	}
	e.writeNoProvider(w, forwarded, nil)
}

// pending429 keeps a superseded provider's limit response unread while another
// provider is tried, so it can still be passed through if the fallback fails
// without a response of its own. The request body is never drained here, so a
// slow or stalled limit body cannot delay the fallback.
type pending429 struct {
	p      *providerRuntime
	resp   *http.Response
	cancel context.CancelFunc
}

func (p *pending429) close() {
	p.cancel()
	_ = p.resp.Body.Close()
}

// maxBuffered429Body bounds how much of a last upstream 429 body is kept in
// memory. A larger body spills to a temporary file instead, so pass-through
// knows the actual received length (and whether the upstream truncated the
// body) before writing response headers while memory stays bounded.
const maxBuffered429Body = 256 << 10

// create429Spool creates the temporary file for an oversized 429 body. Tests
// replace it to simulate a spool write failure.
var create429Spool = func() (*os.File, error) {
	return os.CreateTemp("", "fluffle-429-*.tmp")
}

// last429PassThroughTimeout bounds how long the edge waits on the last
// provider's 429 body before abandoning the pass-through. The client's request
// context also cancels it if the client goes away.
const last429PassThroughTimeout = 30 * time.Second

type provider429Failure struct {
	header   http.Header
	body     []byte // in-memory prefix; the whole body when spool is nil
	spool    *os.File
	length   int64
	complete bool
	provider string
	status   int
	release  func()
}

// captureLast429 prepares the last usable provider's 429 response for
// pass-through. It reads the body under last429PassThroughTimeout, keeping at
// most maxBuffered429Body in memory and spilling any excess to a temporary
// file. A truncated read drops Content-Length before headers are written; a
// complete body keeps the upstream headers intact.
func captureLast429(p *providerRuntime, resp *http.Response, cancel context.CancelFunc) *provider429Failure {
	timer := time.AfterFunc(last429PassThroughTimeout, cancel)
	header := resp.Header.Clone()
	fail := &provider429Failure{
		header:   header,
		provider: p.cfg.Name,
		status:   resp.StatusCode,
	}
	release := func() {
		timer.Stop()
		cancel()
		_ = resp.Body.Close()
		if fail.spool != nil {
			name := fail.spool.Name()
			_ = fail.spool.Close()
			_ = os.Remove(name)
			fail.spool = nil
		}
	}
	fail.release = release

	buf := make([]byte, 32<<10)
	var readErr error
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			fail.length += int64(n)
			if len(fail.body) < maxBuffered429Body {
				take := maxBuffered429Body - len(fail.body)
				if take > len(chunk) {
					take = len(chunk)
				}
				fail.body = append(fail.body, chunk[:take]...)
				chunk = chunk[take:]
			}
			if len(chunk) > 0 {
				if fail.spool == nil {
					f, ferr := create429Spool()
					if ferr != nil {
						log.Printf("provider: 429 spool failed provider=%s: %v", p.cfg.Name, ferr)
						readErr = ferr
						break
					}
					fail.spool = f
				}
				if _, werr := fail.spool.Write(chunk); werr != nil {
					log.Printf("provider: 429 spool write failed provider=%s: %v", p.cfg.Name, werr)
					readErr = werr
					break
				}
			}
		}
		if err != nil {
			if err != io.EOF {
				readErr = err
			}
			break
		}
	}
	fail.complete = readErr == nil
	if !fail.complete {
		// The body was cut short (upstream closed early or the timeout fired);
		// do not advertise a Content-Length larger than what is passed through.
		header.Del("Content-Length")
	}
	return fail
}

// buildProviderRequest builds the outbound request for one provider: its own
// base URL/path prefix, model rewrite, request encoding, auth and extra
// headers, and its own outbound session header.
func (e *Edge) buildProviderRequest(r *http.Request, body []byte, p *providerRuntime, forwarded bool, sid, conversation, primaryHeader string) (*http.Request, []byte, error) {
	target := strings.TrimRight(p.cfg.BaseURL, "/") + p.cfg.PathPrefix + r.URL.Path
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}

	plain := rewriteRequestModel(body, p.cfg.Model)
	// A real client gzips JSON requests to an OpenCode host. The client cannot
	// do that here (its base URL is this node), so the edge compresses on the
	// way out and leaves the body plain inside the network.
	outBody := plain
	gzipped := false
	if shouldGzipFor(p.cfg, r.Method, r.Header, plain) {
		if compressed, gerr := gzipBody(plain); gerr == nil {
			outBody = compressed
			gzipped = true
		} else {
			log.Printf("gzip: %v", gerr)
		}
	}

	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(outBody))
	if err != nil {
		return nil, nil, err
	}
	copyHeader(req.Header, r.Header)
	req.Header.Del("Host")
	req.Header.Del("Content-Length")
	req.ContentLength = int64(len(outBody))
	StripHopByHop(req.Header)
	stripInternal(req.Header)
	e.ApplyClientIdentity(req.Header)
	if gzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}

	// The client's credential is a placeholder. Replace it with this provider's
	// own local key in whatever header it expects, then add its extras.
	req.Header.Del("Authorization")
	if h := p.cfg.AuthHeader; h != "" {
		req.Header.Set(h, p.cfg.AuthValue(p.key))
	}
	for k, v := range p.cfg.ExtraHeaders {
		req.Header.Set(k, v)
	}

	// A provider whose session header differs from the node's affinity header
	// still receives a conversation id in its own header.
	if p.cfg.SessionHeader != "" && !strings.EqualFold(p.cfg.SessionHeader, primaryHeader) {
		if req.Header.Get(p.cfg.SessionHeader) == "" {
			value := sid
			if value == "" {
				value = conversation
			}
			if value != "" {
				if forwarded {
					value = e.upstreamSession(value, true)
				}
				req.Header.Set(p.cfg.SessionHeader, value)
			}
		}
	}
	return req, outBody, nil
}

// finish429 passes the last upstream limit response through. For the legacy
// single-provider spent-plan path, the existing hub failover still runs before
// 429 pass-through.
func (e *Edge) finish429(w http.ResponseWriter, r *http.Request, body []byte, wantServedBy bool, servedByID, sid, conversation string, subagent bool, fwd Forwarder, fail *provider429Failure) {
	if fail.release != nil {
		defer fail.release()
	}
	// Only a complete 429 body that fit in memory can be classified for the
	// legacy spent-plan failover. A spooled large body or a truncated read is
	// passed through rather than moving the account on an unclassified or
	// partially parsed 429.
	if fail.status == http.StatusTooManyRequests && fwd != nil && fail.spool == nil && fail.complete && !shortTermLimit(fail.body) {
		if peer := fwd.Failover(r.Context(), sid, conversation, subagent); peer != "" {
			// The plan is spent: this is a rate-limit switch, so the conversation
			// keeps its representation and is not summarized. SetMoved travels too
			// for an older hub.
			SetDirectSwitch(r.Header)
			if fwd.Forward(w, r, body, peer) {
				return
			}
		}
	}
	copyHeader(w.Header(), fail.header)
	StripHopByHop(w.Header())
	stripInternal(w.Header())
	if wantServedBy {
		w.Header().Set(HeaderServedBy, servedByID)
	}
	status := fail.status
	if status == 0 {
		status = http.StatusTooManyRequests
	}
	w.WriteHeader(status)
	if len(fail.body) > 0 {
		if _, err := w.Write(fail.body); err != nil {
			return
		}
	}
	if fail.spool != nil {
		if _, err := fail.spool.Seek(0, io.SeekStart); err != nil {
			log.Printf("provider: %d pass-through failed provider=%s: %v", status, fail.provider, err)
			return
		}
		if _, err := io.Copy(w, fail.spool); err != nil {
			log.Printf("provider: %d pass-through interrupted provider=%s: %v", status, fail.provider, err)
		}
	}
}

func providerReasonText(reason string) string {
	switch reason {
	case reasonWeeklyFull:
		return "weekly quota full (weekly_full)"
	case reasonRateLimited:
		return "rate limited / cooling down (rate_limited)"
	case reasonOpenDesignBlocked:
		return "blocked after rate limit (open_design_blocked)"
	case reasonEgressCool:
		return "egress cooling down (egress_cooling)"
	case reasonEgressFailed:
		return "egress failed (egress_failure)"
	case reasonUnavailable:
		return "unavailable"
	case reasonHintUnavailable:
		return "not tried: selected provider is unavailable (hint_unavailable)"
	default:
		if reason == "" {
			return reasonUnavailable
		}
		return reason
	}
}

// writeNoProvider answers a request when no configured provider is usable
// before sending: a readable 503 naming every provider and its reason, without
// dialing any upstream.
func (e *Edge) writeNoProvider(w http.ResponseWriter, forwarded bool, unavailable []providerSkip) {
	parts := make([]string, 0, len(unavailable))
	allEgress := len(unavailable) > 0
	for _, s := range unavailable {
		parts = append(parts, s.name+": "+providerReasonText(s.reason))
		if s.reason != reasonEgressCool {
			allEgress = false
		}
	}
	message := "no provider is available"
	if len(parts) > 0 {
		message += ": " + strings.Join(parts, "; ")
	}
	if allEgress {
		if forwarded {
			w.Header().Set(HeaderNotServed, "1")
			w.Header().Set(HeaderEgressFailed, "1")
		}
		message += "; upstream egress failed: the upstream could not be reached before the request was sent"
	}
	http.Error(w, message, http.StatusServiceUnavailable)
}

// upstreamSession returns the id this node sends upstream for a session.
// Local sessions keep theirs; relayed ones get an id derived for this key.
func (e *Edge) upstreamSession(sid string, forwarded bool) string {
	if sid == "" || !forwarded {
		return sid
	}
	return session.Derive(e.salt, sid, e.cfg.KeyID)
}

// sessionHeaders are the headers a real OpenCode client sends for one
// conversation. When a session is relayed they must all switch to ids derived
// for this key, or the upstream sees a mix of derived and original ids.
var sessionHeaders = []string{
	"X-Opencode-Session",
	"X-Opencode-Session-Id",
	"X-Session-Affinity",
	"X-Session-Id",
	"X-Opencode-Parent-Session-Id",
	"X-Parent-Session-Id",
}

// rewriteSessionHeaders replaces every session, affinity and parent id with
// the id this key derives from it. Derivation is deterministic, so a header
// pair that was equal stays equal and a parent/child relation is preserved.
func (e *Edge) rewriteSessionHeaders(h http.Header) {
	seen := make(map[string]bool, len(sessionHeaders)+len(e.providers)+1)
	names := append([]string{e.SessionHeader()}, sessionHeaders...)
	for _, p := range e.providers {
		names = append(names, p.cfg.SessionHeader)
	}
	for _, name := range names {
		if name == "" {
			continue
		}
		key := strings.ToLower(name)
		if seen[key] {
			continue
		}
		seen[key] = true
		if v := h.Get(name); v != "" {
			h.Set(name, e.upstreamSession(v, true))
		}
	}
}

// DecodeRequestBody returns the plain body when it arrived gzipped, and
// removes the encoding headers so nothing downstream decodes it twice. A body
// that cannot be decoded is returned as it came, with its headers untouched.
// The hub uses it too, so it never hands compressed bytes to the compactor.
func DecodeRequestBody(h http.Header, body []byte) []byte {
	if len(body) == 0 || !strings.EqualFold(strings.TrimSpace(h.Get("Content-Encoding")), "gzip") {
		return body
	}
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return body
	}
	plain, err := io.ReadAll(zr)
	closeErr := zr.Close()
	if err != nil || closeErr != nil {
		return body
	}
	h.Del("Content-Encoding")
	h.Del("Content-Length")
	return plain
}

// shouldGzip reports whether the outbound request body must be compressed.
// A real client gzips every JSON POST to an OpenCode host; request_encoding
// can force or disable that for another upstream or for diagnosis.
func (e *Edge) shouldGzip(method string, h http.Header, body []byte) bool {
	return shouldGzipFor(e.primaryProviderConfig(), method, h, body)
}

func shouldGzipFor(p config.Provider, method string, h http.Header, body []byte) bool {
	if len(body) == 0 || h.Get("Content-Encoding") != "" {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(p.RequestEncoding)) {
	case "none":
		return false
	case "gzip":
		return true
	}
	return method == http.MethodPost && isOpencodeHost(p.BaseURL) && isJSONHeader(h.Get("Content-Type"))
}

// isJSONHeader reports whether a Content-Type is JSON, with or without a
// charset parameter.
func isJSONHeader(contentType string) bool {
	ct := strings.ToLower(strings.TrimSpace(contentType))
	return ct == "application/json" || strings.HasPrefix(ct, "application/json;")
}

func isProviderInvalidRequest(body []byte) bool {
	text := strings.ToLower(string(body))
	for _, marker := range []string{
		"provider.invalid-request",
		"invalidrequesterror",
		"upstream_error",
		"the request could not be completed",
		"expected a valid json body",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

func compactErrorBody(body []byte) string {
	const max = 512
	body = bytes.TrimSpace(body)
	if len(body) > max {
		return string(body[:max]) + "..."
	}
	return string(body)
}

// isOpencodeHost matches the hosts a real client compresses for: https on
// opencode.ai or a subdomain of it.
func isOpencodeHost(baseURL string) bool {
	u, err := url.Parse(baseURL)
	if err != nil || u.Scheme != "https" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "opencode.ai" || strings.HasSuffix(host, ".opencode.ai")
}

// gzipLevelSwitch mirrors the client: default compression until the body is
// large, then level 1 so a big multimodal payload does not stall the request.
const gzipLevelSwitch = 2 * 1024 * 1024

func gzipBody(body []byte) ([]byte, error) {
	level := gzip.DefaultCompression
	if len(body) > gzipLevelSwitch {
		level = gzip.BestSpeed
	}
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, level)
	if err != nil {
		return nil, err
	}
	if _, err := zw.Write(body); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// StripHopByHop removes headers that belong to one connection, not to the
// request. HTTP/2 rejects a forwarded Connection header outright.
func StripHopByHop(h http.Header) {
	for _, name := range strings.Split(h.Get("Connection"), ",") {
		if v := strings.TrimSpace(name); v != "" {
			h.Del(v)
		}
	}
	for _, name := range []string{
		"Connection", "Keep-Alive", "Proxy-Connection",
		"Transfer-Encoding", "Upgrade", "TE", "Trailer",
	} {
		h.Del(name)
	}
}

// copyHeader copies all header values.
func copyHeader(dst, src http.Header) {
	for k, vv := range src {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
}

// shortTermLimit reports whether a 429 is the provider's burst limiter rather
// than a spent plan. Only the burst limiter is passed through: waiting clears
// it, while a spent plan needs another account.
func shortTermLimit(body []byte) bool {
	var v struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &v) != nil {
		return false
	}
	if v.Error.Type == "rate_limit_error" {
		return true
	}
	return strings.HasPrefix(strings.ToLower(v.Error.Message), "rate limit exceeded")
}

// ShortTermLimit reports whether a 429 body is the provider's burst limiter.
// A router uses it to pass the burst limit back to the client rather than
// spending another account on the same request.
func ShortTermLimit(body []byte) bool { return shortTermLimit(body) }

// retryableEgress reports whether a transport error may be retried elsewhere.
// Only a request that never reached the upstream (no WroteRequest) qualifies:
// a dial, DNS or TLS handshake failure. Once bytes were written, the upstream
// may have processed the request, so a retry could duplicate it.
func retryableEgress(wroteRequest bool) bool { return !wroteRequest }

// doUpstream sends tmpl, whose body is body, and retries the same account
// after a pre-connect failure until the retry window ends. wrote reports the
// last attempt's write state: a post-write failure may have reached the
// upstream and is never retried. attempts is the number of tries made.
func (e *Edge) doUpstream(ctx context.Context, tmpl *http.Request, body []byte, window time.Duration) (resp *http.Response, wrote bool, attempts int, err error) {
	deadline := time.Now().Add(window)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	backoff := e.retryBackoffValue()
	for {
		attempts++
		resp, wrote, err = e.attempt(ctx, tmpl, body)
		if err == nil || ctx.Err() != nil || !retryableEgress(wrote) || !time.Now().Before(deadline) {
			return resp, wrote, attempts, err
		}
		wait := backoff
		if remaining := time.Until(deadline); wait > remaining {
			wait = remaining
		}
		log.Printf("upstream: attempt %d failed before the request was written: %v; retrying in %s",
			attempts, err, wait.Round(time.Millisecond))
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, false, attempts, ctx.Err()
		case <-timer.C:
		}
		if backoff < egressRetryMaxDelay {
			backoff *= 2
			if backoff > egressRetryMaxDelay {
				backoff = egressRetryMaxDelay
			}
		}
	}
}

// attempt is one upstream try. The request is rebuilt from tmpl each time so a
// retry replays the same body and headers; the trace records whether the
// attempt wrote the request, the only fact that makes a retry unsafe.
func (e *Edge) attempt(ctx context.Context, tmpl *http.Request, body []byte) (*http.Response, bool, error) {
	var wrote atomic.Bool
	trace := &httptrace.ClientTrace{
		WroteRequest: func(httptrace.WroteRequestInfo) {
			wrote.Store(true)
		},
	}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), tmpl.Method, tmpl.URL.String(), bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	req.Header = tmpl.Header.Clone()
	req.ContentLength = int64(len(body))
	resp, err := e.client.Do(req)
	return resp, wrote.Load(), err
}

// retryWindowValue is the configured window, or the default when unset.
func (e *Edge) retryWindowValue() time.Duration {
	if e != nil && e.retryWindow > 0 {
		return e.retryWindow
	}
	return DefaultEgressRetryWindow
}

// retryBackoffValue is the configured first delay, or the default when unset.
func (e *Edge) retryBackoffValue() time.Duration {
	if e != nil && e.retryBackoff > 0 {
		return e.retryBackoff
	}
	return egressRetryFirstDelay
}

// writeEgressFailure answers a local upstream transport failure. The response
// is a readable 503 rather than a bare 502. The internal retry markers are only
// set on a relayed response; a client-facing local error must not leak them.
func (e *Edge) writeEgressFailure(w http.ResponseWriter, relayed bool) {
	if relayed {
		w.Header().Set(HeaderNotServed, "1")
		w.Header().Set(HeaderEgressFailed, "1")
	}
	http.Error(w, "upstream egress failed: the upstream could not be reached before the request was sent", http.StatusServiceUnavailable)
}

// stripInternal removes headers that belong to this network, not to the request.
// Both prefixes go while old nodes are still connected.
func stripInternal(h http.Header) {
	for k := range h {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-fluffle-") || strings.HasPrefix(lk, "x-trinity-") {
			delete(h, k)
		}
	}
}

// stripForgedInternal removes every client-supplied internal marker before
// routing. Relayed requests arrive over a tunnel and are not passed here, so
// Want-Served-By from a relay is still honoured.
func stripForgedInternal(h http.Header) {
	stripInternal(h)
}

// ring keeps the last max bytes written to it.
type ring struct {
	buf []byte
	max int
}

func (r *ring) Write(p []byte) {
	r.buf = append(r.buf, p...)
	if len(r.buf) > r.max {
		r.buf = r.buf[len(r.buf)-r.max:]
	}
}

func (r *ring) Bytes() []byte { return r.buf }
