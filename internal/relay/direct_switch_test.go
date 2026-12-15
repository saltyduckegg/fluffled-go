package relay

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/compact"
	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/tlsutil"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

// newProviderHubRig builds a hub whose own edge has a provider chain, so its
// placement accounts are the hub's provider accounts rather than one legacy
// node-level account.
func newProviderHubRig(t *testing.T, id string, e *edge.Edge, peers []config.Peer, comp *compact.Manager) *hubRig {
	t.Helper()
	hub := NewHub(e, peers, 0.15, hubStatus(0.01, 0.90), 0.90, comp)
	hub.Rnd = func() float64 { return 0 }
	hub.ID = id
	hub.KeyID = id
	hub.ClusterID = testCluster
	hub.SaltFP = SaltFingerprint(testSalt + ":" + id)
	hub.Status = hub.StatusHandler(providerStatusHandler(id, config.KindHub, id, 0.01, 0.90, nil))

	dir := t.TempDir()
	cert, err := tlsutil.LoadOrCreate(dir+"/cert.pem", dir+"/key.pem")
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	r := &hubRig{t: t, id: id, edge: e, hub: hub, addr: ln.Addr().String(), fp: tlsutil.Fingerprint(cert), ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				s, err := tunnel.Wrap(conn)
				if err != nil {
					return
				}
				_ = hub.ServeSession(s)
			}(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return r
}

func providerChain(t *testing.T, minimaxURL, odURL, goURL string) []config.Provider {
	t.Helper()
	dir := t.TempDir()
	mm := writeProviderKey(t, dir, "minimax.txt", "mm-key")
	od := writeProviderKey(t, dir, "open-design.key", "od-key")
	goKey := writeProviderKey(t, dir, "opencode-go.key", "go-key")
	providers := []config.Provider{}
	if minimaxURL != "" {
		providers = append(providers, config.Provider{
			Name: "minimax", BaseURL: minimaxURL, PathPrefix: "",
			SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
			AuthHeader: "Authorization", AuthScheme: "Bearer", KeyFile: mm,
			Model: "DeepSeek-Flash", CooldownSeconds: 60,
		})
	}
	if odURL != "" {
		providers = append(providers, config.Provider{
			Name: "open-design", BaseURL: odURL, PathPrefix: "",
			SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
			AuthHeader: "Authorization", AuthScheme: "Bearer", KeyFile: od,
			Model: "deepseek-v4.1-flash-eco", CooldownSeconds: 60,
		})
	}
	if goURL != "" {
		providers = append(providers, config.Provider{
			Name: "opencode-go", BaseURL: goURL, PathPrefix: "/inference/go/openai",
			SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
			UsageURL: "/usage", UsageKey: "opencode",
			AuthHeader: "Authorization", AuthScheme: "Bearer", KeyFile: goKey,
			CooldownSeconds: 60,
		})
	}
	return providers
}

func nodeProviderStatus(id string, pct, headroom float64, provs []providerStatusEntry) statusEntry {
	now := time.Now()
	return statusEntry{
		s:          health.Status{MonthlyPct: pct, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: headroom, At: now},
		key:        id,
		role:       config.KindNode,
		serveLocal: true,
		at:         now,
		providers:  provs,
	}
}

func putCachedStatus(h *Hub, id string, e statusEntry) {
	h.mu.Lock()
	if h.cached == nil {
		h.cached = map[string]statusEntry{}
	}
	h.cached[id] = e
	h.mu.Unlock()
}

func allowanceProvider(name string, usable bool, reason string) providerStatusEntry {
	now := time.Now()
	return providerStatusEntry{
		Name: name, Usable: usable, Reason: reason,
		Cooling: reason == "rate_limited", MonthlyPct: 0.1, Headroom: 0.8,
		ResetAt: now.Add(10 * 24 * time.Hour),
	}
}

// AC5: a node/minimax account is its own hub placement account with unknown
// usage (drawn at the floor weight, no borrowed metrics); the 90/10 rule still
// gives OpenDesign its 90% draw and the non-OpenDesign branch can pick MiniMax.
func TestHubPlacesMiniMaxAccountAsUnknownUsage(t *testing.T) {
	now := time.Now()
	h := newProviderTestHub(now, func() float64 { return 0.999999 })
	h.mu.Lock()
	e := h.cached["laptop"]
	e.providers = []providerStatusEntry{
		{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: now.Add(5 * 24 * time.Hour)},
		{Name: "minimax", Usable: true},
		{Name: "opencode-go", Usable: false, Reason: "unavailable"},
	}
	h.cached["laptop"] = e
	h.mu.Unlock()

	p, ok := h.selectNode(context.Background(), "", "sess-minimax", "conv-minimax")
	if !ok {
		t.Fatal("selectNode refused with a usable minimax account")
	}
	if p.Account != "laptop/minimax" || p.Provider != "minimax" ||
		p.Rule != placementRuleOpenDesign || p.Branch != placementBranchNonOpenDesign {
		t.Fatalf("non-OpenDesign placement = %+v; want laptop/minimax", p)
	}
	if !p.UsageUnknown {
		t.Fatalf("minimax placement borrowed usage metrics: %+v", p)
	}
	ps := h.PlacementStatus()
	if ps == nil || ps.ProviderHint != "minimax" || ps.ProviderAccount != "laptop/minimax" {
		t.Fatalf("placement status = %+v", ps)
	}

	h.Rnd = func() float64 { return 0 }
	p, ok = h.selectNode(context.Background(), "", "sess-minimax-od", "conv-minimax-od")
	if !ok || p.Account != "laptop/open-design" || p.Branch != placementBranchOpenDesign {
		t.Fatalf("OpenDesign draw = %+v ok=%v", p, ok)
	}
}

// AC16 (non-OpenCode -> OpenCode): a rate-limited OpenDesign account is left for
// the hub's OpenCode account, which receives the conversation raw, and a later
// turn stays raw there.
func TestDirectSwitchOpenDesignToOpencode(t *testing.T) {
	logs := captureLog(t)
	var calls int32
	comp := countingCompactor(t, &calls)
	goUp := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := testProviderEdge(t, "hub-a", providerChain(t, "", "", goUp.srv.URL))
	a := newProviderHubRig(t, "hub-a", e, []config.Peer{
		{ID: "entry", Kind: config.KindNode, Token: "entry-token"},
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
	}, comp)
	a.hub.Rnd = func() float64 { return 0 }
	laptopMux := http.NewServeMux()
	laptopMux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"provider":"laptop"}`)
	})
	laptop := startHubSession(t, a.hub, "laptop", "la", laptopMux)
	defer laptop.Close()

	putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.8, []providerStatusEntry{
		{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: time.Now().Add(5 * 24 * time.Hour)},
		{Name: "opencode-go", Usable: true, Headroom: 0.8, MonthlyPct: 0.01, ResetAt: time.Now().Add(30 * 24 * time.Hour)},
	}))
	entry := newEdge(t, "entry", "http://entry.test")
	s := joinPlacementNode(t, a, entry.AccountFingerprint(), identityStatusHandler("entry", config.KindNode, "entry-key", 0.5, 0.5, nil))

	first := sendPlacementTurn(t, s, a.id, "sess-od-go", "conv-od-go", "", "", true)
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first turn = %d", first.StatusCode)
	}

	// The OpenDesign account is now rate limited; the laptop's OpenCode account
	// is also unavailable, so the hub's own OpenCode account is the only target.
	putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.1, []providerStatusEntry{
		allowanceProvider("open-design", false, "rate_limited"),
		allowanceProvider("opencode-go", false, "unavailable"),
	}))
	second := sendPlacementTurn(t, s, a.id, "sess-od-go", "conv-od-go", "", "laptop/open-design", false)
	if second.StatusCode != http.StatusOK {
		t.Fatalf("direct switch = %d (%s)", second.StatusCode, readAll(second))
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor calls = %d; want 0", got)
	}
	reqs := goUp.requests()
	if len(reqs) != 1 || string(reqs[0].body) != placementTestBody {
		t.Fatalf("opencode requests = %d body=%q; want one raw conversation", len(reqs), firstBody(reqs))
	}
	if text := logs.String(); !strings.Contains(text, "reason=rate-limit switch") ||
		!strings.Contains(text, "move laptop/open-design -> hub-a/opencode-go") {
		t.Fatalf("logs missing the rate-limit move: %s", text)
	}

	// A later turn on the new account stays raw while it is usable.
	third := sendPlacementTurn(t, s, a.id, "sess-od-go", "conv-od-go", "", "hub-a/opencode-go", false)
	if third.StatusCode != http.StatusOK {
		t.Fatalf("later turn = %d (%s)", third.StatusCode, readAll(third))
	}
	if atomic.LoadInt32(&calls) != 0 {
		t.Fatalf("later turn ran the compactor")
	}
	reqs = goUp.requests()
	if len(reqs) != 2 || string(reqs[1].body) != placementTestBody {
		t.Fatalf("later turn body = %q; want raw", firstBody(reqs))
	}
}

// AC16 (OpenCode -> non-OpenCode): a rate-limited OpenCode account is left for
// the hub's OpenDesign account, raw in both the switching and later turns.
func TestDirectSwitchOpencodeToOpenDesign(t *testing.T) {
	logs := captureLog(t)
	var calls int32
	comp := countingCompactor(t, &calls)
	odUp := newRecUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	goUp := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := testProviderEdge(t, "hub-a", providerChain(t, "", odUp.srv.URL, goUp.srv.URL))
	a := newProviderHubRig(t, "hub-a", e, []config.Peer{
		{ID: "entry", Kind: config.KindNode, Token: "entry-token"},
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
	}, comp)
	draws := 0
	a.hub.Rnd = func() float64 {
		draws++
		if draws%2 == 1 {
			return 0.95 // 10% non-OpenDesign branch
		}
		return 0
	}
	laptopMux := http.NewServeMux()
	laptopMux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"provider":"laptop"}`)
	})
	laptop := startHubSession(t, a.hub, "laptop", "la", laptopMux)
	defer laptop.Close()

	putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.8, []providerStatusEntry{
		{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: time.Now().Add(5 * 24 * time.Hour)},
		{Name: "opencode-go", Usable: true, Headroom: 0.8, MonthlyPct: 0.0, ResetAt: time.Now().Add(30 * 24 * time.Hour)},
	}))
	entry := newEdge(t, "entry", "http://entry.test")
	s := joinPlacementNode(t, a, entry.AccountFingerprint(), identityStatusHandler("entry", config.KindNode, "entry-key", 0.99, 0.5, nil))

	first := sendPlacementTurn(t, s, a.id, "sess-go-od", "conv-go-od", "", "", true)
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first turn = %d", first.StatusCode)
	}
	// From here every draw takes the deterministic 90% OpenDesign branch.
	a.hub.Rnd = func() float64 { return 0 }
	putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.1, []providerStatusEntry{
		{Name: "open-design", Usable: false, Reason: "unavailable", Headroom: 0, MonthlyPct: 0.2, ResetAt: time.Now().Add(5 * 24 * time.Hour)},
		allowanceProvider("opencode-go", false, "rate_limited"),
	}))
	second := sendPlacementTurn(t, s, a.id, "sess-go-od", "conv-go-od", "", "laptop/opencode-go", false)
	if second.StatusCode != http.StatusOK {
		t.Fatalf("direct switch = %d (%s)", second.StatusCode, readAll(second))
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor calls = %d; want 0", got)
	}
	reqs := odUp.requests()
	if len(reqs) != 1 || !strings.Contains(string(reqs[0].body), "PRIVATE PREFIX") ||
		strings.Contains(string(reqs[0].body), "THE SUMMARY") {
		t.Fatalf("open-design requests = %d body=%q; want one raw conversation", len(reqs), firstBody(reqs))
	}
	if goUp.count() != 0 {
		t.Fatalf("opencode upstream contacted: %d", goUp.count())
	}
	if text := logs.String(); !strings.Contains(text, "reason=rate-limit switch") {
		t.Fatalf("logs missing the rate-limit move: %s", text)
	}

	third := sendPlacementTurn(t, s, a.id, "sess-go-od", "conv-go-od", "", "hub-a/open-design", false)
	if third.StatusCode != http.StatusOK {
		t.Fatalf("later turn = %d", third.StatusCode)
	}
	if atomic.LoadInt32(&calls) != 0 {
		t.Fatal("later turn ran the compactor")
	}
	reqs = odUp.requests()
	if len(reqs) != 2 || !strings.Contains(string(reqs[1].body), "PRIVATE PREFIX") ||
		strings.Contains(string(reqs[1].body), "THE SUMMARY") {
		t.Fatalf("later turn body = %q; want raw", firstBody(reqs))
	}
}

// AC15/AC17: a rate-limited provider move forwards a never-summarized
// conversation raw and reuses an existing cached summary without a new call.
func TestDirectSwitchPreservesRepresentation(t *testing.T) {
	t.Run("never summarized stays raw", func(t *testing.T) {
		var calls int32
		comp := countingCompactor(t, &calls)
		goUp := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := testProviderEdge(t, "hub-a", providerChain(t, "", "", goUp.srv.URL))
		a := newProviderHubRig(t, "hub-a", e, []config.Peer{
			{ID: "entry", Kind: config.KindNode, Token: "entry-token"},
			{ID: "laptop", Kind: config.KindNode, Token: "la"},
		}, comp)
		laptopMux := http.NewServeMux()
		laptopMux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
		laptop := startHubSession(t, a.hub, "laptop", "la", laptopMux)
		defer laptop.Close()
		putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.8, []providerStatusEntry{
			{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: time.Now().Add(5 * 24 * time.Hour)},
		}))
		entry := newEdge(t, "entry", "http://entry.test")
		s := joinPlacementNode(t, a, entry.AccountFingerprint(), identityStatusHandler("entry", config.KindNode, "entry-key", 0.5, 0.5, nil))
		if r := sendPlacementTurn(t, s, a.id, "sess-raw", "conv-raw", "", "", true); r.StatusCode != http.StatusOK {
			t.Fatalf("first turn = %d", r.StatusCode)
		}
		putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.1, []providerStatusEntry{
			allowanceProvider("open-design", false, "rate_limited"),
		}))
		if r := sendPlacementTurn(t, s, a.id, "sess-raw", "conv-raw", "", "laptop/open-design", false); r.StatusCode != http.StatusOK {
			t.Fatalf("switch = %d", r.StatusCode)
		}
		reqs := goUp.requests()
		if len(reqs) != 1 || string(reqs[0].body) != placementTestBody {
			t.Fatalf("raw switch body = %q", firstBody(reqs))
		}
		if atomic.LoadInt32(&calls) != 0 {
			t.Fatalf("compactor calls = %d; want 0", atomic.LoadInt32(&calls))
		}
	})

	t.Run("cached summary reused", func(t *testing.T) {
		var calls int32
		comp := countingCompactor(t, &calls)
		goUp := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := testProviderEdge(t, "hub-a", providerChain(t, "", "", goUp.srv.URL))
		a := newProviderHubRig(t, "hub-a", e, []config.Peer{
			{ID: "entry", Kind: config.KindNode, Token: "entry-token"},
			{ID: "laptop", Kind: config.KindNode, Token: "la"},
		}, comp)
		laptopMux := http.NewServeMux()
		laptopMux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
		laptop := startHubSession(t, a.hub, "laptop", "la", laptopMux)
		defer laptop.Close()
		putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.8, []providerStatusEntry{
			{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: time.Now().Add(5 * 24 * time.Hour)},
		}))
		entry := newEdge(t, "entry", "http://entry.test")
		s := joinPlacementNode(t, a, entry.AccountFingerprint(), identityStatusHandler("entry", config.KindNode, "entry-key", 0.5, 0.5, nil))
		if r := sendPlacementTurn(t, s, a.id, "sess-cached", "conv-cached", "", "", true); r.StatusCode != http.StatusOK {
			t.Fatalf("first turn = %d", r.StatusCode)
		}
		// Pre-summarize the conversation through the same manager, as an earlier
		// move would have.
		if _, err := comp.Prepare(context.Background(), "conv-cached", []byte(placementTestBody), true); err != nil {
			t.Fatalf("pre-summarize: %v", err)
		}
		before := atomic.LoadInt32(&calls)
		putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.1, []providerStatusEntry{
			allowanceProvider("open-design", false, "rate_limited"),
		}))
		if r := sendPlacementTurn(t, s, a.id, "sess-cached", "conv-cached", "", "laptop/open-design", false); r.StatusCode != http.StatusOK {
			t.Fatalf("switch = %d", r.StatusCode)
		}
		reqs := goUp.requests()
		if len(reqs) != 1 || !strings.Contains(string(reqs[0].body), "THE SUMMARY") ||
			strings.Contains(string(reqs[0].body), "PRIVATE PREFIX") {
			t.Fatalf("cached switch body = %q; want the summary", firstBody(reqs))
		}
		if got := atomic.LoadInt32(&calls); got != before {
			t.Fatalf("compactor calls grew from %d to %d; want reuse", before, got)
		}
	})
}

// AC19: a plan-spent 429 at a peer account is an in-request rate-limit switch;
// the hub's OpenDesign fallback receives the body the peer already got, raw and
// without a summariser call.
func TestHubFallbackAfterPeerRateLimitIsRaw(t *testing.T) {
	odUp := newRecUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	e := testProviderEdge(t, "hub-a", providerChain(t, "", odUp.srv.URL, ""))
	var calls int32
	h := &Hub{
		ID: "hub-a", KeyID: "hub-a", targetPct: 0.90,
		edge:     e,
		status:   hubStatus(0.01, 0.90),
		affinity: map[string]string{},
		cached:   map[string]statusEntry{},
		links: map[string]*link{"peer": {kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"plan spent"}}`)),
			}, nil
		})}},
		compactor: countingCompactor(t, &calls),
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "sess-peer-429")
	rec := httptest.NewRecorder()
	h.serveTarget(rec, req, "sess-peer-429", "conv-peer-429", []byte(placementTestBody), "peer", false, true,
		statusEntry{}, false, "", -1, nil, false, "opencode-go")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want the raw fallback served", rec.Code)
	}
	reqs := odUp.requests()
	if len(reqs) != 1 || !strings.Contains(string(reqs[0].body), "PRIVATE PREFIX") ||
		strings.Contains(string(reqs[0].body), "THE SUMMARY") {
		t.Fatalf("fallback body = %q; want the raw conversation", firstBody(reqs))
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor calls = %d; want 0", got)
	}
}

// C1: a direct move whose target peer fails with a transport error (not a
// plan-spent 429) is not a raw rate switch. The fallback serves a different
// account, which never received the conversation the peer was sent, so it gets
// a summary; with no compactor the fallback is refused rather than forwarded
// raw.
func TestDirectPeerTransportFailureSummarizes(t *testing.T) {
	newHub := func(t *testing.T, calls *int32) (*Hub, *recUpstream) {
		t.Helper()
		odUp := newRecUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
		e := testProviderEdge(t, "hub-a", providerChain(t, "", odUp.srv.URL, ""))
		h := &Hub{
			ID: "hub-a", KeyID: "hub-a", targetPct: 0.90,
			edge:     e,
			status:   hubStatus(0.01, 0.90),
			affinity: map[string]string{},
			cached:   map[string]statusEntry{},
			links: map[string]*link{"peer": {kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("dial tcp 10.0.0.2:443: no route to host")
			})}},
		}
		if calls != nil {
			h.compactor = countingCompactor(t, calls)
		}
		return h, odUp
	}
	directMove := func(h *Hub) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", "sess-peer-unreachable")
		rec := httptest.NewRecorder()
		h.serveTarget(rec, req, "sess-peer-unreachable", "conv-peer-unreachable", []byte(placementTestBody),
			"peer", true, false, statusEntry{}, false, "", -1, nil, true, "open-design")
		return rec
	}

	t.Run("summarized fallback", func(t *testing.T) {
		var calls int32
		h, odUp := newHub(t, &calls)
		rec := directMove(h)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d (%s); want the summarized fallback served", rec.Code, rec.Body.String())
		}
		reqs := odUp.requests()
		if len(reqs) != 1 || !strings.Contains(string(reqs[0].body), "THE SUMMARY") ||
			strings.Contains(string(reqs[0].body), "PRIVATE PREFIX") {
			t.Fatalf("fallback body = %q; want only the summary", firstBody(reqs))
		}
		if got := atomic.LoadInt32(&calls); got != 1 {
			t.Fatalf("compactor calls = %d; want 1", got)
		}
	})

	t.Run("no compactor refuses instead of forwarding raw", func(t *testing.T) {
		h, odUp := newHub(t, nil)
		rec := directMove(h)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d (%s); want 503", rec.Code, rec.Body.String())
		}
		if got := odUp.count(); got != 0 {
			t.Fatalf("fallback upstream requests = %d; want none: the raw body must not be forwarded", got)
		}
	})
}

// AC20/AC18: the journal names the account a rate-limit switch moved to, and a
// later non-rate-limit move to a third account still summarizes.
func TestDirectSwitchJournalAndLaterMove(t *testing.T) {
	_ = captureLog(t)
	var calls int32
	comp := countingCompactor(t, &calls)
	goUp := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := testProviderEdge(t, "hub-a", providerChain(t, "", "", goUp.srv.URL))
	a := newProviderHubRig(t, "hub-a", e, []config.Peer{
		{ID: "entry", Kind: config.KindNode, Token: "entry-token"},
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
	}, comp)
	a.hub.PlacementJournal = OpenHubPlacementJournal(t.TempDir()+"/placement.jsonl", a.id, testSalt)
	var laptopMu sync.Mutex
	var laptopBody []byte
	laptopMux := http.NewServeMux()
	laptopMux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		laptopMu.Lock()
		laptopBody = b
		laptopMu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	laptop := startHubSession(t, a.hub, "laptop", "la", laptopMux)
	defer laptop.Close()
	putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.8, []providerStatusEntry{
		{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: time.Now().Add(5 * 24 * time.Hour)},
	}))
	entry := newEdge(t, "entry", "http://entry.test")
	s := joinPlacementNode(t, a, entry.AccountFingerprint(), identityStatusHandler("entry", config.KindNode, "entry-key", 0.5, 0.5, nil))
	const session, conv = "sess-journal", "conv-journal"
	if r := sendPlacementTurn(t, s, a.id, session, conv, "", "", true); r.StatusCode != http.StatusOK {
		t.Fatalf("first turn = %d", r.StatusCode)
	}
	putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.1, []providerStatusEntry{
		allowanceProvider("open-design", false, "rate_limited"),
		allowanceProvider("opencode-go", false, "unavailable"),
	}))
	if r := sendPlacementTurn(t, s, a.id, session, conv, "", "laptop/open-design", false); r.StatusCode != http.StatusOK {
		t.Fatalf("direct switch = %d", r.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor calls after the direct switch = %d", got)
	}
	entryRow, found := a.hub.PlacementJournal.lookup(movedKey(session, conv))
	wantAccount := a.hub.PlacementJournal.account(a.id, a.edge.AccountFingerprint(), "opencode-go")
	if !found || entryRow.account != wantAccount {
		t.Fatalf("journal row = %+v found=%v; want account %q", entryRow, found, wantAccount)
	}

	// OpenDesign is usable again: a manual move to it must summarize.
	putCachedStatus(a.hub, "laptop", nodeProviderStatus("laptop", 0.5, 0.8, []providerStatusEntry{
		{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: time.Now().Add(5 * 24 * time.Hour)},
		{Name: "opencode-go", Usable: true, Headroom: 0.8, MonthlyPct: 0.01, ResetAt: time.Now().Add(30 * 24 * time.Hour)},
	}))
	third := sendPlacementTurn(t, s, a.id, session, conv, "", "laptop/open-design", false)
	if third.StatusCode != http.StatusOK {
		t.Fatalf("manual move = %d", third.StatusCode)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("compactor calls after the manual move = %d; want 1", got)
	}
	laptopMu.Lock()
	gotBody := string(laptopBody)
	laptopMu.Unlock()
	if !strings.Contains(gotBody, "THE SUMMARY") || strings.Contains(gotBody, "PRIVATE PREFIX") {
		t.Fatalf("the third account body = %q; want only the summary", gotBody)
	}
}

// AC22: the legacy move header alone still marks a move, and the direct switch
// always travels with it.
func TestLegacyAndDirectMoveMarkersTravelTogether(t *testing.T) {
	h := http.Header{}
	h.Set(edge.LegacyHeaderMoved, "1")
	if !edge.Moved(h) {
		t.Fatal("a legacy move header was not read")
	}
	d := http.Header{}
	edge.SetDirectSwitch(d)
	if !edge.Moved(d) || !edge.DirectSwitch(d) {
		t.Fatalf("direct switch markers = %v", d)
	}
}

func firstBody(reqs []recReq) string {
	if len(reqs) == 0 {
		return ""
	}
	return string(reqs[len(reqs)-1].body)
}
