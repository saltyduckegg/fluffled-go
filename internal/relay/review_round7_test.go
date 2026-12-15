package relay

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// Blocking one node's OpenDesign account must not block a different node's or
// the hub's own OpenDesign account; only the exact blocked account is excluded.
func TestOpenDesignBlockScopedPerAccount(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	_ = captureLog(t)
	h := newProviderTestHub(now, func() float64 { return 0 })
	h.priority = []string{"laptop", "node-b", "hub-b", "node-c"}
	h.cached["node-b"] = statusEntry{
		s: health.Status{
			MonthlyPct: 0.10, ResetAt: now.Add(5 * 24 * time.Hour),
			Headroom: 0.80, At: now,
		},
		key: "node-b", role: config.KindNode, serveLocal: true, at: time.Now(),
		providers: []providerStatusEntry{{
			Name: "open-design", Usable: true, Headroom: 0.80,
			MonthlyPct: 0.10, ResetAt: now.Add(5 * 24 * time.Hour),
		}},
	}

	h.RecordOpenDesignBlock("laptop/open-design", now)
	if blocked, _ := h.openDesignAccountBlock("laptop/open-design"); !blocked {
		t.Fatal("laptop/open-design block not recorded")
	}
	for _, other := range []string{"node-b/open-design", "hub-a/open-design"} {
		if blocked, _ := h.openDesignAccountBlock(other); blocked {
			t.Fatalf("%s was blocked by laptop/open-design block", other)
		}
	}

	ctx := context.Background()
	eNodeB, ok := h.entryOf(ctx, "node-b")
	if !ok {
		t.Fatal("node-b status unavailable")
	}
	acctsB := h.accountsForEntry("node-b", eNodeB, now)
	var nodeBOD *hubAccount
	for i := range acctsB {
		if acctsB[i].Provider == openDesignProviderName {
			nodeBOD = &acctsB[i]
		}
	}
	if nodeBOD == nil || !nodeBOD.Usable || nodeBOD.Reason != "" {
		t.Fatalf("node-b/open-design = %+v; want usable despite laptop block", nodeBOD)
	}

	eLaptop, ok := h.entryOf(ctx, "laptop")
	if !ok {
		t.Fatal("laptop status unavailable")
	}
	acctsL := h.accountsForEntry("laptop", eLaptop, now)
	for _, acct := range acctsL {
		switch acct.Provider {
		case openDesignProviderName:
			if acct.Usable || acct.Reason != "open-design blocked" {
				t.Fatalf("laptop/open-design = usable %v reason %q; want blocked", acct.Usable, acct.Reason)
			}
		case "opencode-go":
			if !acct.Usable {
				t.Fatalf("laptop/opencode-go = %+v; want usable", acct)
			}
		}
	}

	selfEntry := statusEntry{
		s: health.Status{
			MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour),
			Headroom: 0.95, At: now,
		},
		key: "hub-a", role: config.KindHub, serveLocal: true, at: now,
		providers: []providerStatusEntry{{
			Name: "open-design", Usable: true, Headroom: 0.95,
			MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour),
		}},
	}
	findSelfOD := func() *hubAccount {
		for _, acct := range h.accountsForEntry("", selfEntry, now) {
			if acct.Provider == openDesignProviderName {
				a := acct
				return &a
			}
		}
		return nil
	}
	selfOD := findSelfOD()
	if selfOD == nil || !selfOD.Usable || selfOD.Reason != "" {
		t.Fatalf("hub-a/open-design = %+v; want usable despite peer node block", selfOD)
	}

	h.RecordOpenDesignBlock("hub-a/open-design", now)
	selfOD = findSelfOD()
	if selfOD == nil || selfOD.Usable || selfOD.Reason != "open-design blocked" {
		t.Fatalf("hub-a/open-design = %+v; want blocked by its own block", selfOD)
	}

	p, ok := h.selectNode(ctx, "", "sess-od-scope", "conv-od-scope")
	if !ok {
		t.Fatal("selectNode refused with an unblocked OpenDesign account")
	}
	if p.Account != "node-b/open-design" || p.Rule != placementRuleOpenDesign || p.Branch != placementBranchOpenDesign {
		t.Fatalf("selection = %+v; want node-b/open-design on 90/10 OpenDesign branch", p)
	}
	byID := map[string]placementNode{}
	for _, c := range p.Candidates {
		byID[c.ID] = c
	}
	if c, ok := byID["node-b/open-design"]; !ok || c.Usable == nil || !*c.Usable {
		t.Fatalf("node-b/open-design candidate = %+v ok=%v; want usable", c, ok)
	}
	if c, ok := byID["laptop/open-design"]; !ok || c.Usable == nil || *c.Usable || c.Reason != "open-design blocked" {
		t.Fatalf("laptop/open-design candidate = %+v ok=%v; want blocked", c, ok)
	}
}

// A hub's own edge honours shared state only for its own account, never for a
// blocked OpenDesign account on another node.
func TestHubOpenDesignBlockCheckerScopedToSelfAccount(t *testing.T) {
	keyFile := writeProviderKey(t, t.TempDir(), "od.key", "dummy-key")
	e := testProviderEdge(t, "hub-self", []config.Provider{{
		Name: "open-design", BaseURL: "http://127.0.0.1:1",
		AuthHeader: "Authorization", AuthScheme: "Bearer",
		KeyFile: keyFile, Model: "od-model",
	}})
	h := NewHub(e, nil, 0.15, func(context.Context) (health.Status, bool) {
		return health.Status{}, false
	}, 0.90, nil)
	h.ID = "hub-self"
	h.KeyID = "hub-self"

	odStatus := func() (blocked, usable bool, reason string) {
		for _, ps := range e.ProviderStatuses() {
			if ps.Name == openDesignProviderName {
				return ps.Blocked, ps.Usable, ps.Reason
			}
		}
		t.Fatal("open-design provider status missing")
		return false, false, ""
	}

	h.RecordOpenDesignBlock("node-a/open-design", time.Now())
	blocked, usable, reason := odStatus()
	if blocked || !usable || reason != "" {
		t.Fatalf("hub-self open-design after node-a block = blocked:%v usable:%v reason:%q; want usable", blocked, usable, reason)
	}

	h.RecordOpenDesignBlock("hub-self/open-design", time.Now())
	blocked, usable, reason = odStatus()
	if !blocked || usable || reason != "open_design_blocked" {
		t.Fatalf("hub-self open-design after own block = blocked:%v usable:%v reason:%q; want blocked", blocked, usable, reason)
	}
}

// A probe started against an older block generation must not clear a newer 429
// block; only a probe claimed against the current generation can recover it.
func TestHubStaleProbeResultDoesNotClearNewerBlock(t *testing.T) {
	_ = captureLog(t)
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := t0
	hub := &Hub{
		ID: "hub-a", KeyID: "hub-a", targetPct: 0.90,
		links: map[string]*link{},
	}
	hub.Now = func() time.Time { return now }

	newerDetected := t0.Add(5*time.Hour + 10*time.Minute)
	var probeCalls int32
	hub.links["laptop"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		call := atomic.AddInt32(&probeCalls, 1)
		if call == 1 {
			// A real request gets a new 429 while the old probe is in flight.
			hub.RecordOpenDesignBlock("laptop/open-design", newerDetected)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"probe":true,"provider":"open-design","ok":true,"statusCode":200}`)),
		}, nil
	})}

	hub.RecordOpenDesignBlock("laptop/open-design", t0)
	now = t0.Add(5 * time.Hour)
	hub.ProviderTick(context.Background())
	if got := atomic.LoadInt32(&probeCalls); got != 1 {
		t.Fatalf("probe calls = %d; want 1", got)
	}
	st := hub.ProviderStateSnapshot()
	wantUntil := newerDetected.Add(5 * time.Hour)
	if len(st) != 1 || !st[0].Blocked || st[0].RecoveredAt != (time.Time{}) ||
		st[0].LastProbeResult == "success" || st[0].ProbeAttempts != 0 ||
		!st[0].BlockedUntil.Equal(wantUntil) || !st[0].NextProbeAt.Equal(wantUntil) {
		t.Fatalf("state after stale probe 200 = %+v; want newer block until %s preserved", st, wantUntil)
	}

	now = wantUntil
	hub.ProviderTick(context.Background())
	if got := atomic.LoadInt32(&probeCalls); got != 2 {
		t.Fatalf("probe calls after newer window = %d; want 2", got)
	}
	st = hub.ProviderStateSnapshot()
	if len(st) != 1 || st[0].Blocked || st[0].LastProbeResult != "success" ||
		!st[0].RecoveredAt.Equal(now) || !st[0].NextProbeAt.IsZero() || st[0].ProbeAttempts != 1 {
		t.Fatalf("state after current-generation probe 200 = %+v; want recovered", st)
	}
}
