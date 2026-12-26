package edge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

func relayedChatRequest(session, body string) *http.Request {
	req := chatRequest(session, body)
	req = req.WithContext(tunnel.WithRelayed(req.Context()))
	return req
}

// A hub-selected provider hint serves exactly that provider, ignoring the
// local priority chain, and the internal hint never reaches an upstream.
func TestProviderHintForcesSingleProvider(t *testing.T) {
	p1 := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)))
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	req := relayedChatRequest("sess-hint-oc", body)
	req.Header.Set(HeaderProviderHint, "opencode-go")
	rec := serveChat(e, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("hinted opencode response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 0 || p2.count() != 1 {
		t.Fatalf("hinted opencode requests = p1:%d p2:%d; want 0/1", p1.count(), p2.count())
	}
	got := p2.requests()[0]
	if got.path != "/inference/go/openai/v1/chat/completions" {
		t.Fatalf("opencode path = %q", got.path)
	}
	if got.header.Get("Authorization") != "Bearer "+testKeyTwo {
		t.Fatalf("opencode auth = %q", got.header.Get("Authorization"))
	}
	if got.header.Get(HeaderProviderHint) != "" {
		t.Fatal("provider hint leaked upstream")
	}
	if string(got.body) != body {
		t.Fatalf("opencode body changed model: %s", got.body)
	}

	req = relayedChatRequest("sess-hint-od", body)
	req.Header.Set(HeaderProviderHint, "open-design")
	rec = serveChat(e, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("hinted open-design response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("hinted open-design requests = p1:%d p2:%d; want 1/1", p1.count(), p2.count())
	}
	got = p1.requests()[0]
	if got.header.Get("Authorization") != "Bearer "+testKeyOne {
		t.Fatalf("open-design auth = %q", got.header.Get("Authorization"))
	}
	if got.header.Get(HeaderProviderHint) != "" {
		t.Fatal("provider hint leaked upstream on the open-design request")
	}
	if !strings.Contains(string(got.body), `"model":"deepseek-v4.1-flash-eco"`) {
		t.Fatalf("open-design model not rewritten: %s", got.body)
	}

	// A client-forged hint is stripped: the normal priority chain picks
	// open-design even when the client asks for opencode-go.
	p1reqs, p2reqs := p1.count(), p2.count()
	forged := chatRequest("sess-forged", body)
	forged.Header.Set(HeaderProviderHint, "opencode-go")
	rec = serveChat(e, forged)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("forged hint response = %d %q; want normal priority pick", rec.Code, rec.Body.String())
	}
	if p1.count() != p1reqs+1 || p2.count() != p2reqs {
		t.Fatalf("forged hint requests = p1:%d p2:%d; want the forged hint ignored", p1.count(), p2.count())
	}
	if p1.requests()[p1.count()-1].header.Get(HeaderProviderHint) != "" {
		t.Fatal("forged hint leaked upstream")
	}

	// An unknown hint degrades to the normal priority chain.
	unknown := relayedChatRequest("sess-unknown", body)
	unknown.Header.Set(HeaderProviderHint, "does-not-exist")
	rec = serveChat(e, unknown)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("unknown hint response = %d %q", rec.Code, rec.Body.String())
	}
}

// An OpenDesign window-exhaustion 429 starts the long block (five hours when
// no Retry-After is given), transparently retries OpenCode for the same
// request, and leaves OpenCode Go isolated as the usable fallback.
func TestOpenDesignWindow429BlocksAndRetriesOpenCode(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"model_window_limit"}}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(func() time.Time { return now })
	logs := captureLogs(t)
	var reported int32
	var reportAt time.Time
	var reportMu sync.Mutex
	e.SetOpenDesignBlockReporter(func(provider string, at time.Time) {
		atomic.AddInt32(&reported, 1)
		reportMu.Lock()
		reportAt = at
		reportMu.Unlock()
	})

	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`
	rec := serveChat(e, chatRequest("sess-429", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("429 transparent retry = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d; want 1/1", p1.count(), p2.count())
	}
	if atomic.LoadInt32(&reported) != 1 {
		t.Fatalf("block reporter calls = %d; want 1", atomic.LoadInt32(&reported))
	}
	reportMu.Lock()
	if !reportAt.Equal(base) {
		t.Fatalf("report time = %s; want %s", reportAt, base)
	}
	reportMu.Unlock()

	states := statusMap(t, e)
	od := states["open-design"]
	if od["blocked"] != true || od["usable"] != false {
		t.Fatalf("open-design block state = %v", od)
	}
	wantUntil := base.Add(5 * time.Hour).UTC().Format(time.RFC3339)
	if od["blockedUntil"] != wantUntil || od["nextProbeAt"] != wantUntil {
		t.Fatalf("open-design blockedUntil/nextProbeAt = %v/%v; want %s (default block)",
			od["blockedUntil"], od["nextProbeAt"], wantUntil)
	}
	if states["opencode-go"]["usable"] != true || states["opencode-go"]["blocked"] != false ||
		states["opencode-go"]["cooling"] != false {
		t.Fatalf("opencode-go was affected by the OpenDesign block: %v", states["opencode-go"])
	}

	// After the short provider cooldown expires, the Retry-After-derived block
	// still keeps OpenDesign unavailable while OpenCode Go serves new sessions.
	now = base.Add(121 * time.Second)
	states = statusMap(t, e)
	if states["open-design"]["reason"] != "open_design_blocked" || states["open-design"]["usable"] != false {
		t.Fatalf("open-design after cooldown expiry = %v", states["open-design"])
	}
	if states["opencode-go"]["usable"] != true {
		t.Fatalf("opencode-go after cooldown expiry = %v", states["opencode-go"])
	}
	rec = serveChat(e, chatRequest("sess-after", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("new session during block = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 {
		t.Fatalf("OpenDesign was contacted during its block: %d requests", p1.count())
	}
	for _, secret := range []string{testKeyOne, testKeyTwo} {
		if strings.Contains(logs.String(), secret) || strings.Contains(providerStatusesJSON(t, e), secret) {
			t.Fatalf("secret %q leaked in logs/status", secret)
		}
	}
}

// A hub-initiated probe executes exactly one minimal OpenAI-compatible request
// using OpenDesign's own base URL, path prefix, model, auth and extra headers
// with an ephemeral session id, leaves real session stickiness untouched, and
// a 2xx result clears the block and records recovery.
func TestOpenDesignProbeMinimalRequestAndRecovery(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"model_window_limit"}}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) {
			p1.PathPrefix = "/od"
			p1.ExtraHeaders["X-Probe"] = "yes"
		},
	})
	e.SetNow(func() time.Time { return now })

	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`
	rec := serveChat(e, chatRequest("client-session", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("initial 429 retry = %d %q", rec.Code, rec.Body.String())
	}
	e.provMu.Lock()
	before := *e.provSessions["client-session"]
	sessionCountBefore := len(e.provSessions)
	e.provMu.Unlock()

	// Advance to the block expiry and reset the fake to answer 200.
	now = base.Add(5 * time.Hour)
	p1.set(http.StatusOK, `{"choices":[{"message":{"content":"ok"}}]}`)
	beforeReqs := p1.count()
	statusCalled := false
	statusHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		statusCalled = true
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	h := WrapProviderControlStatus(statusHandler, e)

	// A local (non-tunnel) request cannot trigger a probe; it sees status.
	local := httptest.NewRequest(http.MethodPost, "/status?provider_probe=1", strings.NewReader(`{"provider":"open-design"}`))
	localRec := httptest.NewRecorder()
	h.ServeHTTP(localRec, local)
	if !statusCalled || p1.count() != beforeReqs {
		t.Fatalf("local probe request reached probe control: statusCalled=%v p1=%d", statusCalled, p1.count())
	}

	// A relayed hub control message runs exactly one probe.
	statusCalled = false
	control := httptest.NewRequest(http.MethodPost, "/status?provider_probe=1", strings.NewReader(`{"provider":"open-design","account":"node-1/open-design"}`))
	control = control.WithContext(tunnel.WithRelayed(control.Context()))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, control)
	if rec.Code != http.StatusOK {
		t.Fatalf("probe control status = %d %q", rec.Code, rec.Body.String())
	}
	if statusCalled {
		t.Fatal("relayed probe control fell through to status handler")
	}
	var reply struct {
		Probe      bool   `json:"probe"`
		Provider   string `json:"provider"`
		OK         bool   `json:"ok"`
		StatusCode int    `json:"statusCode"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &reply); err != nil {
		t.Fatalf("probe reply: %v (%s)", err, rec.Body.String())
	}
	if !reply.Probe || !reply.OK || reply.StatusCode != http.StatusOK || reply.Provider != "open-design" {
		t.Fatalf("probe reply = %+v", reply)
	}
	if p1.count() != beforeReqs+1 {
		t.Fatalf("probe requests = %d; want exactly one", p1.count()-beforeReqs)
	}
	preq := p1.requests()[p1.count()-1]
	if preq.method != http.MethodPost || preq.path != "/od/v1/chat/completions" {
		t.Fatalf("probe request = %s %s", preq.method, preq.path)
	}
	if preq.header.Get("Authorization") != "Bearer "+testKeyOne {
		t.Fatalf("probe auth = %q", preq.header.Get("Authorization"))
	}
	if preq.header.Get("X-Probe") != "yes" || preq.header.Get("X-Provider") != "open-design" {
		t.Fatalf("probe extra headers = %v", preq.header)
	}
	var payload map[string]any
	if err := json.Unmarshal(preq.body, &payload); err != nil {
		t.Fatalf("probe body: %v (%s)", err, preq.body)
	}
	if payload["model"] != "deepseek-v4.1-flash-eco" {
		t.Fatalf("probe model = %v", payload["model"])
	}
	if mt, _ := payload["max_tokens"].(float64); mt != 1 {
		t.Fatalf("probe max_tokens = %v; want 1", payload["max_tokens"])
	}
	if payload["stream"] != false {
		t.Fatalf("probe stream = %v; want false", payload["stream"])
	}
	probeSession := preq.header.Get("X-Session-Id")
	if !strings.HasPrefix(probeSession, "fluffle-probe-") || probeSession == "client-session" {
		t.Fatalf("probe session header = %q; want an ephemeral probe id", probeSession)
	}
	if strings.Contains(string(preq.body), "client-session") || strings.Contains(string(preq.body), "hi") {
		t.Fatalf("probe body reused client data: %s", preq.body)
	}

	e.provMu.Lock()
	after := *e.provSessions["client-session"]
	sessionCountAfter := len(e.provSessions)
	e.provMu.Unlock()
	if sessionCountAfter != sessionCountBefore || after != before {
		t.Fatalf("probe changed session stickiness: before=%+v count=%d after=%+v count=%d",
			before, sessionCountBefore, after, sessionCountAfter)
	}

	states := statusMap(t, e)
	od := states["open-design"]
	if od["blocked"] != false || od["usable"] != true || od["lastProbeResult"] != "success" ||
		od["probeAttempts"] != float64(1) || od["recoveredAt"] != now.UTC().Format(time.RFC3339) ||
		od["lastProbeAt"] != now.UTC().Format(time.RFC3339) {
		t.Fatalf("open-design after successful probe = %v", od)
	}
	if od["blockedUntil"] != nil || od["nextProbeAt"] != nil {
		t.Fatalf("successful probe left block times: %v", od)
	}

	// 90% OpenDesign priority resumes on the next new session (the edge's
	// local priority chain picks OpenDesign first again).
	p1.set(http.StatusOK, `{"provider":"open-design"}`)
	p1Before := p1.count()
	rec = serveChat(e, chatRequest("after-recovery", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("after recovery response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != p1Before+1 {
		t.Fatalf("OpenDesign was not selected after recovery")
	}
}

func TestOpenDesignProbeFailureDetailAndReschedule(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"model_window_limit"}}`)
	p2 := newFakeUpstream(t, http.StatusOK, `ok`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(func() time.Time { return now })
	serveChat(e, chatRequest("s1", `{"model":"m"}`))
	now = base.Add(5 * time.Hour)

	for _, tc := range []struct {
		code   int
		detail string
	}{
		{http.StatusInternalServerError, "http_500"},
		{http.StatusTooManyRequests, "http_429"},
		{http.StatusUnauthorized, "http_401"},
	} {
		p1.set(tc.code, `{}`)
		res := e.ProbeProvider(context.Background(), "open-design")
		if res.OK || res.Error != tc.detail {
			t.Fatalf("probe code %d = %+v; want failure %s", tc.code, res, tc.detail)
		}
		states := statusMap(t, e)
		od := states["open-design"]
		wantNext := now.Add(5 * time.Hour).UTC().Format(time.RFC3339)
		if od["blocked"] != true || od["lastProbeResult"] != "failed" || od["lastProbeError"] != tc.detail ||
			od["blockedUntil"] != wantNext || od["nextProbeAt"] != wantNext ||
			od["lastProbeAt"] != now.UTC().Format(time.RFC3339) {
			t.Fatalf("after failed probe %d state = %v; want next %s", tc.code, od, wantNext)
		}
		now = now.Add(5 * time.Hour)
	}

	// Transport error (closed server) and timeout are failures too.
	closed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	p1.srv.Close()
	e2 := newMultiProviderEdge(t, closedURL, p2.srv.URL, multiEdgeOptions{})
	e2.SetNow(func() time.Time { return now })
	e2.provMu.Lock()
	e2.markOpenDesignBlockedForTest(e2.providers[0], now)
	e2.provMu.Unlock()
	res := e2.ProbeProvider(context.Background(), "open-design")
	if res.OK || res.Error != "transport" {
		t.Fatalf("transport probe = %+v; want transport failure", res)
	}
	od := statusMap(t, e2)["open-design"]
	if od["blocked"] != true || od["lastProbeResult"] != "failed" || od["lastProbeError"] != "transport" ||
		od["nextProbeAt"] != now.Add(5*time.Hour).UTC().Format(time.RFC3339) ||
		od["lastProbeAt"] != now.UTC().Format(time.RFC3339) {
		t.Fatalf("transport failure state = %v", od)
	}

	slowDone := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-slowDone:
		}
	}))
	defer func() {
		close(slowDone)
		slow.Close()
	}()
	e3 := newMultiProviderEdge(t, slow.URL, p2.srv.URL, multiEdgeOptions{})
	e3.SetNow(func() time.Time { return now })
	e3.SetProbeTimeout(40 * time.Millisecond)
	e3.provMu.Lock()
	e3.markOpenDesignBlockedForTest(e3.providers[0], now)
	e3.provMu.Unlock()
	res = e3.ProbeProvider(context.Background(), "open-design")
	if res.OK || res.Error != "timeout" {
		t.Fatalf("timeout probe = %+v; want timeout failure", res)
	}
	od = statusMap(t, e3)["open-design"]
	if od["blocked"] != true || od["lastProbeResult"] != "failed" || od["lastProbeError"] != "timeout" ||
		od["nextProbeAt"] != now.Add(5*time.Hour).UTC().Format(time.RFC3339) ||
		od["lastProbeAt"] != now.UTC().Format(time.RFC3339) {
		t.Fatalf("timeout failure state = %v", od)
	}

	// Only OpenDesign is probeable.
	if res := e2.ProbeProvider(context.Background(), "opencode-go"); res.OK || res.Error != "unsupported_provider" {
		t.Fatalf("non-open-design probe = %+v", res)
	}
}

// markOpenDesignBlockedForTest sets local block state without a real 429.
func (e *Edge) markOpenDesignBlockedForTest(p *providerRuntime, now time.Time) {
	// Caller holds provMu; only set fields here so the helper cannot deadlock.
	dur := e.openDesignBlockDuration()
	until := now.Add(dur)
	p.odBlocked = true
	p.odBlockedUntil = until
	p.odNextProbeAt = until
	p.odLastBlockedAt = now
}

func TestOpenDesignDefaultBlockIsFiveHours(t *testing.T) {
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"model_window_limit"}}`)
	p2 := newFakeUpstream(t, http.StatusOK, `ok`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	if got := e.openDesignBlockDuration(); got != 5*time.Hour {
		t.Fatalf("default OpenDesign block = %s; want 5h", got)
	}
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	e.SetNow(fixedNow(base))
	serveChat(e, chatRequest("s-default", `{"model":"m"}`))
	od := statusMap(t, e)["open-design"]
	if od["blockedUntil"] != base.Add(5*time.Hour).UTC().Format(time.RFC3339) {
		t.Fatalf("default block deadline = %v", od["blockedUntil"])
	}
}
