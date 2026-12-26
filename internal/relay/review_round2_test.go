package relay

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// A provider with its own fresh usage snapshot keeps its own headroom and
// freshness: an exhausted or stale node-level snapshot belonging to another
// provider must not mark it unusable.
func TestProviderOwnSnapshotNotPoisonedByNodeLevel(t *testing.T) {
	now := time.Now()
	reset := now.Add(10 * 24 * time.Hour).UTC().Format(time.RFC3339)
	raw := `[{"name":"opencode-go","usable":false,"ok":true,"headroom":0.01,"fresh":true,"reason":"weekly_full","windows":{"monthly":{"percent":99,"resetsAt":"` + reset + `"}}},` +
		`{"name":"backup-go","usable":true,"ok":true,"headroom":0.90,"fresh":true,"windows":{"monthly":{"percent":10,"resetsAt":"` + reset + `"}}}]`
	provs := decodeProviderStatuses(json.RawMessage(raw))
	if len(provs) != 2 {
		t.Fatalf("decoded providers = %+v", provs)
	}

	h := newProviderTestHub(now, func() float64 { return 0.95 }) // non-OpenDesign branch
	h.priority = []string{"laptop"}
	// Without a status of its own the hub is not a candidate, so only the
	// node's provider accounts are drawn.
	h.status = func(context.Context) (health.Status, bool) { return health.Status{}, false }

	cases := []struct {
		name   string
		status health.Status
		stale  bool
	}{
		{
			name:   "exhausted node snapshot",
			status: health.Status{MonthlyPct: 0.99, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.01, At: now},
		},
		{
			name:   "stale node snapshot",
			status: health.Status{MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.90, Stale: true, At: now},
			stale:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := statusEntry{
				s: tc.status, key: "laptop", role: config.KindNode, serveLocal: true,
				stale: tc.stale, at: time.Now(), providers: provs,
			}
			accts := h.accountsForEntry("laptop", e, now)
			var backup, primary *hubAccount
			for i := range accts {
				switch accts[i].Provider {
				case "backup-go":
					backup = &accts[i]
				case "opencode-go":
					primary = &accts[i]
				}
			}
			if backup == nil || primary == nil {
				t.Fatalf("provider accounts missing: %+v", accts)
			}
			if !backup.Usable || backup.Reason != "" || backup.Status.Headroom != 0.90 || backup.Status.Stale {
				t.Fatalf("fresh backup-go inherited node-level state: %+v", backup)
			}
			if primary.Usable || primary.Reason != "unusable" {
				t.Fatalf("exhausted opencode-go = usable=%v reason=%q", primary.Usable, primary.Reason)
			}

			h.cached["laptop"] = e
			p, ok := h.selectNode(context.Background(), "", "sess-r2-f1", "conv-r2-f1")
			if !ok {
				t.Fatal("selectNode refused with a usable provider account")
			}
			if p.Account != "laptop/backup-go" || p.Provider != "backup-go" {
				t.Fatalf("selection = %+v; want the fresh backup-go account", p)
			}
		})
	}
}

// A new conversation under an affinity already placed on a local provider
// account keeps that account's hint instead of falling back to the local
// priority chain and serving another provider raw.
func TestNewConversationUnderPlacedAffinityKeepsProviderHint(t *testing.T) {
	_ = captureLog(t)
	r := newMPLaptopRig(t, 0.99, 0.90, nil)
	calls := 0
	r.hub.hub.Rnd = func() float64 {
		calls++
		if calls%2 == 1 {
			return 0.95 // non-OpenDesign branch
		}
		return 0
	}
	do := func(session, conv, content string) *httptest.ResponseRecorder {
		body := `{"model":"client-model","messages":[{"role":"user","content":"` + content + `"}]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Opencode-Session", session)
		req.Header.Set("X-Opencode-Session-Id", conv)
		rec := httptest.NewRecorder()
		r.nodeEdge.ServeHTTP(rec, req)
		return rec
	}

	first := do("sess-r2-f2", "conv-1", "one")
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("first turn = %d %q", first.Code, first.Body.String())
	}
	r.hub.hub.mu.Lock()
	aff := r.hub.hub.affinity["sess-r2-f2"]
	r.hub.hub.mu.Unlock()
	if aff != "laptop/opencode-go" {
		t.Fatalf("hub affinity = %q; want laptop/opencode-go", aff)
	}
	// Before the new conversation is served, the affinity's account is
	// already the hint for it.
	if got := r.router.LocalProviderHint("sess-r2-f2", "conv-2", false); got != "opencode-go" {
		t.Fatalf("hint for a new conversation = %q; want opencode-go", got)
	}

	second := do("sess-r2-f2", "conv-2", "two")
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("new conversation = %d %q; want opencode-go", second.Code, second.Body.String())
	}
	if r.od.count() != 0 || r.oc.count() != 2 {
		t.Fatalf("accounts contacted od=%d oc=%d; want 0/2", r.od.count(), r.oc.count())
	}
}

// A serve-local grant from a hub that still caches a stale status does not
// lift this node's local provider block: the session keeps being handed to the
// hub instead of looping locally, and it recovers once the hub knows the block.
func TestStaleServeLocalGrantKeepsLocalBlockUntilHubRecovers(t *testing.T) {
	logs := captureLog(t)
	var calls int32
	comp := countingCompactor(t, &calls)
	r := newMPLaptopRigWithCompactor(t, 0.99, 0.90, nil, comp)
	r.hub.hub.PlacementJournal = OpenHubPlacementJournal(filepath.Join(t.TempDir(), "placement.jsonl"), r.hub.id, testSalt)
	r.hub.hub.Rnd = func() float64 { return 0 }
	// The local 429 is recorded on this node but its event does not reach the
	// hub, so the hub's cached status still says OpenDesign is usable.
	r.nodeEdge.SetOpenDesignBlockReporter(func(provider string, at time.Time) {
		r.router.setLocalAccountBlocked(r.router.Local+"/"+provider, true)
	})

	const sessionID = "sess-r2-f3"
	first := r.do(sessionID, blockedLocalMoveBody)
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("first turn = %d %q", first.Code, first.Body.String())
	}
	r.od.set(http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"}}`)
	second := r.do(sessionID, blockedLocalMoveBody)
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("429 transparent retry = %d %q", second.Code, second.Body.String())
	}
	if !r.router.localAccountBlocked("laptop/open-design") {
		t.Fatal("local block not recorded after the OpenDesign 429")
	}

	// The hub still considers OpenDesign usable, so this turn names the blocked
	// account again. The local block must survive that grant.
	third := r.do(sessionID, blockedLocalMoveBody)
	if third.Code == http.StatusOK && third.Body.String() == `{"provider":"opencode-go"}` {
		t.Fatalf("blocked session served raw by the local opencode-go: %q", third.Body.String())
	}
	if !r.router.localAccountBlocked("laptop/open-design") {
		t.Fatal("stale serve-local grant cleared the local block")
	}
	if r.od.count() != 2 || r.oc.count() != 1 {
		t.Fatalf("local providers contacted od=%d oc=%d; want 2/1", r.od.count(), r.oc.count())
	}

	// The hub learns the block (a retried event or a refreshed status cache).
	r.hub.hub.RecordOpenDesignBlock("laptop/open-design", time.Now())
	fourth := r.do(sessionID, blockedLocalMoveBody)
	if fourth.Code != http.StatusOK {
		t.Fatalf("recovered turn = %d %q; want a raw 200 after the hub learned the block", fourth.Code, fourth.Body.String())
	}
	if r.od.count() != 2 || r.oc.count() != 1 {
		t.Fatalf("recovered turn contacted local providers od=%d oc=%d; want 2/1", r.od.count(), r.oc.count())
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("recovered turn ran the compactor %d times; a rate-limit switch is raw", got)
	}
	select {
	case body := <-r.hub.up.bodies:
		if string(body) != blockedLocalMoveBody {
			t.Fatalf("recovered upstream body = %s; want the raw conversation", body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the hub's alternate account did not receive the raw conversation")
	}
	if text := logs.String(); !strings.Contains(text, "move laptop/open-design -> hub-a") ||
		!strings.Contains(text, "reason=local provider account unavailable") {
		t.Fatalf("hub did not report the rate-limit move off the blocked account: %s", text)
	}
}

// A local-fallback session served locally by OpenDesign records the provider
// account that served it, so after a 429 block it is refused or handed to a
// hub instead of being served raw by another local provider.
func TestLocalFallbackBlockedOpenDesignNotServedRaw(t *testing.T) {
	_ = captureLog(t)
	r := newMPLaptopRig(t, 0.99, 0.90, nil)
	r.router.SetLinkHealthy("hub-a", false)
	r.nodeEdge.SetOpenDesignBlockReporter(func(provider string, at time.Time) {
		r.router.ReportOpenDesignBlock(provider, at)
	})

	const sessionID = "sess-r2-f4"
	first := r.do(sessionID, blockedLocalMoveBody)
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("first turn = %d %q", first.Code, first.Body.String())
	}
	rec, _ := r.router.snapshot(sessionID)
	if rec.ServingKey != "laptop/open-design" || rec.Served[sessionID] != "laptop/open-design" {
		t.Fatalf("local record = serving %q served %v; want the OpenDesign account", rec.ServingKey, rec.Served)
	}

	r.od.set(http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"}}`)
	second := r.do(sessionID, blockedLocalMoveBody)
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("429 transparent retry = %d %q", second.Code, second.Body.String())
	}

	third := r.do(sessionID, blockedLocalMoveBody)
	if third.Code == http.StatusOK && third.Body.String() == `{"provider":"opencode-go"}` {
		t.Fatalf("blocked local-fallback session served raw by opencode-go: %q", third.Body.String())
	}
	if r.od.count() != 2 || r.oc.count() != 1 {
		t.Fatalf("local providers contacted od=%d oc=%d; want 2/1", r.od.count(), r.oc.count())
	}
}

// Each due OpenDesign probe gets its own configured timeout: a slow earlier
// probe must not cancel a later one within the same control tick.
func TestTwoDueProbesGetTheirOwnTimeout(t *testing.T) {
	now := time.Now()
	hub := &Hub{
		ID:           "hub-a",
		KeyID:        "hub-a",
		ProbeTimeout: 450 * time.Millisecond,
		Now:          func() time.Time { return now },
		links:        map[string]*link{},
	}
	hub.odStates = map[string]*openDesignAccountState{
		"node-a/open-design": {Account: "node-a/open-design", Blocked: true, BlockedUntil: now, NextProbeAt: now},
		"node-b/open-design": {Account: "node-b/open-design", Blocked: true, BlockedUntil: now, NextProbeAt: now},
	}
	if got := hub.dueProbeCount(now); got != 2 {
		t.Fatalf("due probes = %d; want 2", got)
	}
	hub.links["node-a"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		select {
		case <-time.After(350 * time.Millisecond):
			return &http.Response{StatusCode: http.StatusInternalServerError, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("fail"))}, nil
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	})}
	hub.links["node-b"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		select {
		case <-time.After(350 * time.Millisecond):
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"probe":true,"provider":"open-design","ok":true,"statusCode":200}`))}, nil
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	})}

	// A tick budget sized for a single probe, as the control loop used to
	// derive it, is not long enough for both sequential probes.
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	hub.ProviderTick(ctx)

	states := hub.ProviderStateSnapshot()
	if len(states) != 2 {
		t.Fatalf("probe states = %+v", states)
	}
	for _, st := range states {
		switch st.Account {
		case "node-a/open-design":
			if st.LastProbeResult != "failed" || st.LastProbeError != "http_500" {
				t.Fatalf("first probe = %+v; want http_500", st)
			}
		case "node-b/open-design":
			if st.LastProbeResult != "success" {
				t.Fatalf("second probe = %+v; want success within its own timeout", st)
			}
		}
	}
}
