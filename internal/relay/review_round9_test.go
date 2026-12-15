package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// A stale recovery snapshot captured during an older block must not clear a
// newer active block even when its hub-local revision is higher. Both hubs
// converge on the active block, and a recovery belonging to the active block's
// generation still clears it later.
func TestOpenDesignStaleRecoveryDoesNotClearNewerBlock(t *testing.T) {
	_ = captureLog(t)
	t12 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	t14 := t12.Add(2 * time.Hour)
	t17 := t12.Add(5 * time.Hour)
	t19 := t14.Add(5 * time.Hour)
	t1905 := t19.Add(5 * time.Minute)

	staleRecovery := openDesignAccountState{
		Account:         "laptop/open-design",
		Blocked:         false,
		LastProbeResult: "success",
		LastProbeAt:     t17,
		RecoveredAt:     t17,
		LastBlockedAt:   t12,
		Revision:        2,
		UpdatedAt:       t17,
	}

	hubA := newProviderTestHub(t19, func() float64 { return 0 })
	hubA.Now = func() time.Time { return t14 }
	hubA.RecordOpenDesignBlock("laptop/open-design", t14)
	active := hubA.ProviderStateSnapshot()[0]
	if !active.Blocked || !active.BlockedUntil.Equal(t19) || active.LastBlockedAt != t14 || active.Revision != 1 {
		t.Fatalf("active block = %+v; want blocked until 19:00", active)
	}
	if adoptOpenDesignState(active, staleRecovery) {
		t.Fatal("stale recovery snapshot from the 12:00 block was adopted over the 14:00 block")
	}
	if !adoptOpenDesignState(staleRecovery, active) {
		t.Fatal("newer active block was not preferred over a stale recovery")
	}

	// Exchange the states directly in both directions: the merge is symmetric
	// and both sides produce the active block with the highest revision.
	aRes, changedA := mergeOpenDesignState(active, staleRecovery)
	bRes, changedB := mergeOpenDesignState(staleRecovery, active)
	if !changedA || !changedB || !sameODState(aRes, bRes) {
		t.Fatalf("merge results diverged: a=%+v changed=%v b=%+v changed=%v", aRes, changedA, bRes, changedB)
	}
	if !aRes.Blocked || !aRes.BlockedUntil.Equal(t19) || !aRes.NextProbeAt.Equal(t19) ||
		aRes.LastBlockedAt != t14 || aRes.Revision != 2 {
		t.Fatalf("merged state = %+v; want active block until 19:00 revision 2", aRes)
	}

	// Anti-entropy sync path: hub B holds the stale recovery and pushes it to
	// hub A; A's reply keeps the active block and brings B onto it.
	hubB := newProviderTestHub(t17, func() float64 { return 0 })
	hubB.Now = func() time.Time { return t17 }
	hubB.mergeProviderStates([]openDesignAccountState{staleRecovery})

	body, err := json.Marshal(providerStateEnvelope{States: []openDesignAccountState{staleRecovery}})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	hubA.handleProviderStateSync(rec, httptest.NewRequest(http.MethodPost, "/status?provider_state=1", bytes.NewReader(body)), "hub-b")
	if rec.Code != http.StatusOK {
		t.Fatalf("state sync status = %d", rec.Code)
	}
	var reply providerStateEnvelope
	if err := json.NewDecoder(rec.Body).Decode(&reply); err != nil {
		t.Fatal(err)
	}
	if len(reply.States) != 1 || !reply.States[0].Blocked || !reply.States[0].BlockedUntil.Equal(t19) ||
		reply.States[0].LastBlockedAt != t14 || reply.States[0].Revision != 2 {
		t.Fatalf("sync reply = %+v; want active block until 19:00 revision 2", reply.States)
	}
	replyBody, err := json.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	hubB.handleProviderStateSync(rec, httptest.NewRequest(http.MethodPost, "/status?provider_state=1", bytes.NewReader(replyBody)), "hub-a")
	if rec.Code != http.StatusOK {
		t.Fatalf("state sync to hub B status = %d", rec.Code)
	}
	stateA := hubA.ProviderStateSnapshot()
	stateB := hubB.ProviderStateSnapshot()
	if len(stateA) != 1 || len(stateB) != 1 || !sameODState(stateA[0], stateB[0]) ||
		!stateB[0].Blocked || !stateB[0].BlockedUntil.Equal(t19) || stateB[0].LastBlockedAt != t14 {
		t.Fatalf("hubs did not converge on active block: a=%+v b=%+v", stateA, stateB)
	}

	// A later recovery from the active 14:00 block is legitimate and clears it.
	legit := openDesignAccountState{
		Account:         "laptop/open-design",
		Blocked:         false,
		LastProbeResult: "success",
		LastProbeAt:     t1905,
		RecoveredAt:     t1905,
		LastBlockedAt:   t14,
		Revision:        3,
		UpdatedAt:       t1905,
	}
	hubA.Now = func() time.Time { return t1905 }
	hubB.Now = func() time.Time { return t1905 }
	mergedA := hubA.mergeProviderStates([]openDesignAccountState{legit})
	mergedB := hubB.mergeProviderStates([]openDesignAccountState{legit})
	if len(mergedA) != 1 || len(mergedB) != 1 || !sameODState(mergedA[0], mergedB[0]) ||
		mergedA[0].Blocked || !mergedA[0].RecoveredAt.Equal(t1905) || mergedA[0].Revision != 3 {
		t.Fatalf("legitimate recovery not applied: a=%+v b=%+v", mergedA, mergedB)
	}
}

// A provider account hosted on a peer hub must be propeable over the
// authenticated hub tunnel: ProviderTick on hub A reaches hub B's own edge,
// records a real failed probe (not unsupported_control), and a later 2xx probe
// clears the block on both hubs.
func TestPeerHubOpenDesignProbeControlWorks(t *testing.T) {
	logs := captureLog(t)
	a, b := newTwoHubs(t, nil, nil, nil, nil, 0.5, 0.5)
	mu := sync.Mutex{}
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	setNow := func(t time.Time) {
		mu.Lock()
		now = t
		mu.Unlock()
	}
	a.hub.Now = clock
	b.hub.Now = clock

	up := newRecUpstream(t, http.StatusServiceUnavailable, "busy")
	dir := t.TempDir()
	key := writeProviderKey(t, dir, "od.key", "probe-key")
	b.hub.edge = testProviderEdge(t, "hub-b", []config.Provider{{
		Name: openDesignProviderName, BaseURL: up.srv.URL, PathPrefix: "",
		SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
		AuthHeader: "Authorization", AuthScheme: "Bearer",
		KeyFile: key, Model: "od-model",
	}})

	a.hub.RecordOpenDesignBlock("hub-b/open-design", now)
	eventually(t, func() bool {
		sa, sb := a.hub.ProviderStateSnapshot(), b.hub.ProviderStateSnapshot()
		return len(sa) == 1 && len(sb) == 1 && sameODState(sa[0], sb[0]) && sa[0].Blocked
	})

	// First window: the target hub's edge probes its upstream and returns 503;
	// the probe fails with the real upstream status, not unsupported_control.
	setNow(now.Add(5 * time.Hour))
	firstWindow := now
	up.set(http.StatusServiceUnavailable, "busy")
	a.hub.ProviderTick(context.Background())
	if got := up.count(); got != 1 {
		t.Fatalf("peer hub upstream probe requests = %d; want 1", got)
	}
	eventually(t, func() bool {
		sa, sb := a.hub.ProviderStateSnapshot(), b.hub.ProviderStateSnapshot()
		return len(sa) == 1 && len(sb) == 1 && sameODState(sa[0], sb[0]) &&
			sa[0].ProbeAttempts == 1 && sa[0].LastProbeResult == "failed"
	})
	st := a.hub.ProviderStateSnapshot()[0]
	if !st.Blocked || st.LastProbeError != "http_503" ||
		!st.NextProbeAt.Equal(firstWindow.Add(5*time.Hour)) || !st.BlockedUntil.Equal(firstWindow.Add(5*time.Hour)) {
		t.Fatalf("state after peer hub probe failure = %+v; want blocked with http_503 until next window", st)
	}
	if strings.Contains(logs.String(), "unsupported_control") {
		t.Fatalf("peer hub probe was classified unsupported_control: %s", logs.String())
	}
	reqs := up.requests()
	if len(reqs) != 1 || reqs[0].auth != "Bearer probe-key" || reqs[0].path != "/v1/chat/completions" {
		t.Fatalf("peer hub probe request = %+v; want OpenDesign path and own key", reqs)
	}
	var probeBody map[string]any
	if err := json.Unmarshal(reqs[0].body, &probeBody); err != nil {
		t.Fatalf("decode probe body: %v", err)
	}
	if probeBody["model"] != "od-model" || probeBody["max_tokens"] != float64(1) || probeBody["stream"] != false {
		t.Fatalf("probe body = %s; want minimal OpenDesign probe", reqs[0].body)
	}

	// Second window: a 2xx clears the block on both hubs.
	setNow(now.Add(5 * time.Hour))
	secondWindow := now
	up.set(http.StatusOK, `{"ok":true}`)
	a.hub.ProviderTick(context.Background())
	if got := up.count(); got != 2 {
		t.Fatalf("peer hub upstream probe requests after recovery = %d; want 2", got)
	}
	eventually(t, func() bool {
		sa, sb := a.hub.ProviderStateSnapshot(), b.hub.ProviderStateSnapshot()
		return len(sa) == 1 && len(sb) == 1 && sameODState(sa[0], sb[0]) &&
			!sa[0].Blocked && sa[0].LastProbeResult == "success"
	})
	st = a.hub.ProviderStateSnapshot()[0]
	if st.Blocked || st.ProbeAttempts != 2 || !st.RecoveredAt.Equal(secondWindow) || !st.NextProbeAt.IsZero() {
		t.Fatalf("state after peer hub probe success = %+v; want recovered", st)
	}
}

func fallbackProviderEdge(t *testing.T) (*Hub, *recUpstream, *recUpstream, *int32) {
	t.Helper()
	od := newRecUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	dir := t.TempDir()
	odKey := writeProviderKey(t, dir, "od.key", "sk-fb-od-key")
	ocKey := writeProviderKey(t, dir, "oc.key", "sk-fb-oc-key")
	e := testProviderEdge(t, "hub-a", []config.Provider{
		{
			Name: "open-design", BaseURL: od.srv.URL, SessionHeader: "X-Opencode-Session",
			RequestEncoding: "none", AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: odKey, Model: "od-model",
		},
		{
			Name: "opencode-go", BaseURL: oc.srv.URL, PathPrefix: "/inference/go/openai",
			SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: ocKey, Model: "oc-model",
		},
	})
	var compCalls int32
	comp := countingCompactor(t, &compCalls)
	now := time.Now()
	h := NewHub(e, []config.Peer{
		{ID: "entry", Kind: config.KindNode, Token: "et"},
		{ID: "peer", Kind: config.KindNode, Token: "pt"},
	}, 0.15, func(context.Context) (health.Status, bool) {
		return health.Status{MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.90, At: now}, true
	}, 0.90, comp)
	h.ID = "hub-a"
	h.KeyID = "hub-a"
	h.Rnd = func() float64 { return 0 }
	return h, od, oc, &compCalls
}

// A local fallback after a peer provider account fails must store the provider
// account this hub actually served (hub-a/open-design), not the legacy empty
// account, so the next turn keeps the same account instead of moving.
func TestLocalFallbackStoresProviderAffinityAndKeepsTurn(t *testing.T) {
	logs := captureLog(t)
	h, od, oc, _ := fallbackProviderEdge(t)
	h.mu.Lock()
	h.links["peer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("peer link closed")
	})}
	h.mu.Unlock()

	body := []byte(`{"model":"client-model","messages":[` +
		`{"role":"user","content":"PRIVATE PREFIX"},{"role":"user","content":"two"},` +
		`{"role":"user","content":"three"},{"role":"user","content":"four"},` +
		`{"role":"user","content":"five"},{"role":"user","content":"six"}]}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
	req.Header.Set("X-Opencode-Session", "sess-fallback")
	h.serveTarget(rec, req, "sess-fallback", "conv-fallback", body, "peer", false, true, statusEntry{}, false, "", -1, nil, false, "open-design")

	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("fallback response = %d %q; want 200 from hub-a/open-design", rec.Code, rec.Body.String())
	}
	if od.count() != 1 || oc.count() != 0 {
		t.Fatalf("fallback dispatch od=%d oc=%d; want 1/0", od.count(), oc.count())
	}
	if got := od.requests()[0].header.Get(edge.HeaderProviderHint); got != "" {
		t.Fatalf("provider hint leaked upstream: %q", got)
	}
	h.mu.Lock()
	aff := h.affinity["sess-fallback"]
	h.mu.Unlock()
	if aff != "hub-a/open-design" {
		t.Fatalf("affinity after fallback = %q; want hub-a/open-design", aff)
	}

	p, ok := h.targetPlacementFor(context.Background(), "sess-fallback", "sess-fallback", "conv-fallback", "")
	if !ok || !p.Kept || p.Account != "hub-a/open-design" || p.Provider != "open-design" || p.Node != "" {
		t.Fatalf("next turn placement = %+v ok=%v; want kept hub-a/open-design", p, ok)
	}
	if !strings.Contains(logs.String(), "fallback peer -> hub-a/open-design") ||
		!strings.Contains(logs.String(), "hub: place kept hub-a/open-design") {
		t.Fatalf("logs missing provider fallback/kept lines: %s", logs.String())
	}
}

// When the fallback hub's own OpenDesign account is blocked, the fallback uses
// the next usable provider account and stores that canonical account instead of
// an empty or blocked one.
func TestLocalFallbackSkipsBlockedOpenDesignAndKeepsOpenCode(t *testing.T) {
	_ = captureLog(t)
	h, od, oc, _ := fallbackProviderEdge(t)
	h.RecordOpenDesignBlock("hub-a/open-design", h.now())
	h.mu.Lock()
	h.links["peer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return markedEgress503(), nil
	})}
	h.mu.Unlock()

	rec := httptest.NewRecorder()
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Opencode-Session", "sess-fallback-oc")
	h.serveTarget(rec, req, "sess-fallback-oc", "conv-fallback-oc", []byte(body), "peer", false, true, statusEntry{}, false, "", -1, nil, false, "open-design")

	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("blocked-OpenDesign fallback = %d %q; want opencode-go", rec.Code, rec.Body.String())
	}
	if od.count() != 0 || oc.count() != 1 {
		t.Fatalf("blocked-OpenDesign fallback dispatch od=%d oc=%d; want 0/1", od.count(), oc.count())
	}
	h.mu.Lock()
	aff := h.affinity["sess-fallback-oc"]
	h.mu.Unlock()
	if aff != "hub-a/opencode-go" {
		t.Fatalf("affinity after blocked-OpenDesign fallback = %q; want hub-a/opencode-go", aff)
	}

	// A later turn through the entry tunnel keeps the same provider account
	// without a move or a new placement draw.
	logs := captureLog(t)
	sess := startHubSession(t, h, "entry", "et", http.NotFoundHandler())
	defer sess.Close()
	next := httptest.NewRequest(http.MethodPost, "http://hub-a/v1/chat/completions", strings.NewReader(`{"model":"client-model","messages":[{"role":"user","content":"next"}]}`))
	next.Header.Set("X-Opencode-Session", "sess-fallback-oc")
	next.Header.Set("X-Opencode-Session-Id", "conv-fallback-oc")
	resp, err := sess.Transport().RoundTrip(next)
	if err != nil {
		t.Fatal(err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(respBody) != `{"provider":"opencode-go"}` {
		t.Fatalf("second turn = %d %q; want opencode-go", resp.StatusCode, respBody)
	}
	if od.count() != 0 || oc.count() != 2 {
		t.Fatalf("second turn dispatch od=%d oc=%d; want 0/2", od.count(), oc.count())
	}
	h.mu.Lock()
	aff = h.affinity["sess-fallback-oc"]
	h.mu.Unlock()
	if aff != "hub-a/opencode-go" {
		t.Fatalf("affinity after second turn = %q; want hub-a/opencode-go", aff)
	}
	text := logs.String()
	if !strings.Contains(text, "hub: place kept hub-a/opencode-go") {
		t.Fatalf("logs missing kept account line: %s", text)
	}
	if strings.Contains(text, "move ") || strings.Contains(text, "fallback ") {
		t.Fatalf("second turn treated the kept account as a move: %s", text)
	}
}
