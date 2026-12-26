package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/status"
)

// F1: the 10% non-OpenDesign branch falls back to the usable OpenDesign
// account instead of indexing an empty candidate slice.
func TestSelectNodeFallsBackToOpenDesignWhenNonODPoolEmpty(t *testing.T) {
	now := time.Now()
	h := newProviderTestHub(now, func() float64 { return 0.95 })
	h.status = func(context.Context) (health.Status, bool) {
		return health.Status{MonthlyPct: 0.90, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.01, At: now}, true
	}
	h.priority = []string{"laptop"}
	h.cached = map[string]statusEntry{
		"laptop": {
			s:          health.Status{MonthlyPct: 0.10, ResetAt: now.Add(10 * 24 * time.Hour), Headroom: 0.80, At: now},
			key:        "laptop",
			role:       config.KindNode,
			serveLocal: true,
			at:         time.Now(),
			providers: []providerStatusEntry{
				{Name: "open-design", Usable: true, Headroom: 0, MonthlyPct: 0, ResetAt: now.Add(5 * 24 * time.Hour)},
				{Name: "opencode-go", Usable: false, Headroom: 0.01, MonthlyPct: 0.50, ResetAt: now.Add(10 * 24 * time.Hour), Reason: "weekly_full"},
			},
		},
	}
	p, ok := h.selectNode(context.Background(), "", "sess-f1", "conv-f1")
	if !ok {
		t.Fatal("selectNode refused with usable OpenDesign and empty non-OpenDesign pool")
	}
	if p.Account != "laptop/open-design" || p.Rule != placementRuleOpenDesign || p.Branch != placementBranchOpenDesign {
		t.Fatalf("selection = %+v; want OpenDesign fallback", p)
	}
}

// F2: a locally served provider-account session keeps its provider hint on a
// later compacted turn instead of switching to the higher-priority provider.
func TestLocalProviderHintKeepsProviderAcrossCompaction(t *testing.T) {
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
	big := `{"model":"client-model","messages":[{"role":"user","content":"` + strings.Repeat("x", 6000) + `"}]}`
	rec1 := r.do("sess-f2", big)
	if rec1.Code != http.StatusOK || rec1.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("first turn = %d %q", rec1.Code, rec1.Body.String())
	}
	if r.od.count() != 0 || r.oc.count() != 1 {
		t.Fatalf("first turn accounts od=%d oc=%d; want 0/1", r.od.count(), r.oc.count())
	}
	small := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`
	rec2 := r.do("sess-f2", small)
	if rec2.Code != http.StatusOK || rec2.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("compacted turn switched provider: %d %q", rec2.Code, rec2.Body.String())
	}
	if r.od.count() != 0 || r.oc.count() != 2 {
		t.Fatalf("compacted turn accounts od=%d oc=%d; want 0/2", r.od.count(), r.oc.count())
	}
	routerRec, _ := r.router.snapshot("sess-f2")
	r.hub.hub.mu.Lock()
	aff := r.hub.hub.affinity["sess-f2"]
	r.hub.hub.mu.Unlock()
	if aff != "laptop/opencode-go" || routerRec.ServingKey != "laptop/opencode-go" {
		t.Fatalf("recorded account changed: affinity=%q serving=%q", aff, routerRec.ServingKey)
	}
}

// F3: each non-OpenDesign provider uses its own snapshot, including zero
// headroom and its own freshness, instead of inheriting node-level fields.
func TestProviderSnapshotHeadroomZeroAndFreshness(t *testing.T) {
	now := time.Now()
	reset := now.Add(10 * 24 * time.Hour).Format(time.RFC3339)
	raw := `[{"name":"opencode-go","usable":true,"ok":true,"headroom":0.8,"fresh":true,"windows":{"monthly":{"percent":5,"resetsAt":"` + reset + `"}}},` +
		`{"name":"backup-go","usable":true,"ok":true,"headroom":0,"fresh":true,"windows":{"monthly":{"percent":100,"resetsAt":"` + reset + `"}}}]`
	e := statusEntry{
		s:          health.Status{MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.80, At: now},
		key:        "node",
		role:       config.KindNode,
		serveLocal: true,
		at:         time.Now(),
		providers:  decodeProviderStatuses(json.RawMessage(raw)),
	}
	h := newProviderTestHub(now, nil)
	accts := h.accountsForEntry("node", e, now)
	var backup *hubAccount
	for i := range accts {
		if accts[i].AccountID == "node/backup-go" {
			backup = &accts[i]
		}
	}
	if backup == nil {
		t.Fatalf("backup-go account missing: %+v", accts)
	}
	if backup.Usable || backup.Reason != "unusable" || backup.Status.Headroom != 0 || backup.Status.MonthlyPct != 1.0 {
		t.Fatalf("zero-headroom provider inherited another snapshot: %+v", backup)
	}

	staleRaw := `[{"name":"backup-go","usable":true,"ok":true,"headroom":0.8,"fresh":false,"windows":{"monthly":{"percent":10,"resetsAt":"` + reset + `"}}}]`
	stale := e
	stale.providers = decodeProviderStatuses(json.RawMessage(staleRaw))
	staleAccts := h.accountsForEntry("node", stale, now)
	if len(staleAccts) != 1 || staleAccts[0].Usable || staleAccts[0].Reason != "unusable" || !staleAccts[0].Status.Stale {
		t.Fatalf("stale provider snapshot treated as usable: %+v", staleAccts)
	}
}

// F4: a minimal legacy single-provider config with no explicit provider name
// stays one node-level account and emits no providers[] list, both when built
// programmatically and when loaded from disk.
func TestLegacyMinimalProviderStaysNodeLevel(t *testing.T) {
	now := time.Now()
	h := newProviderTestHub(now, nil)
	checkLegacy := func(t *testing.T, label string, e *edge.Edge) {
		t.Helper()
		if e.HasProvidersList() {
			t.Fatalf("%s: minimal legacy edge reported a providers list", label)
		}
		if got := e.StatusProviders(); len(got) != 0 {
			t.Fatalf("%s: StatusProviders = %+v; want nil/empty", label, got)
		}
		store := &status.Store{}
		store.Set(meter.Snapshot{
			Monthly:   meter.Window{Percent: 5, ResetsAt: now.Add(20 * 24 * time.Hour)},
			FetchedAt: now,
		})
		handler := status.HandlerWithOptions(status.Options{
			ID: "old", Role: config.KindNode, Providers: e.StatusProviders, Now: func() time.Time { return now },
		}, "old", store)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/status", nil))
		if strings.Contains(rr.Body.String(), `"providers":[`) {
			t.Fatalf("%s: /status emitted providers[]: %s", label, rr.Body.String())
		}
		h.links["old"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
			return &http.Response{
				StatusCode: rr.Code,
				Header:     rr.Header().Clone(),
				Body:       io.NopCloser(bytes.NewReader(rr.Body.Bytes())),
			}, nil
		})}
		entry, ok := h.fetchStatus(context.Background(), "old")
		if !ok {
			t.Fatalf("%s: hub fetchStatus failed", label)
		}
		if len(entry.providers) != 0 {
			t.Fatalf("%s: hub decoded provider accounts from legacy status: %+v", label, entry.providers)
		}
		accts := h.accountsForEntry("old", entry, now)
		if len(accts) != 1 || accts[0].AccountID != "old" || accts[0].Provider != "" || !accts[0].Usable {
			t.Fatalf("%s: hub accounts = %+v; want one legacy old account with no provider", label, accts)
		}
	}

	key := writeProviderKey(t, t.TempDir(), "key.txt", "k")
	cfgProg := &config.Config{
		ID: "old", KeyID: "old", SessionSalt: testSalt,
		Provider:       config.Provider{BaseURL: "http://127.0.0.1:1", SessionHeader: "X-Session-Id"},
		KeyFile:        key,
		ClientIdentity: config.ClientIdentity{Mode: "off"},
	}
	edgeProg, err := edge.New(cfgProg, "")
	if err != nil {
		t.Fatalf("programmatic edge.New: %v", err)
	}
	checkLegacy(t, "programmatic", edgeProg)

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	body := `{"id":"old","role":"node","listen":"127.0.0.1:0","provider":{"base_url":"https://upstream.example.com","session_header":"X-Session-Id"},"key_file":"` +
		strings.ReplaceAll(key, `\`, `\\`) + `","key_id":"old","session_salt":"` + testSalt + `"}`
	if err := os.WriteFile(cfgPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgLoaded, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	edgeLoaded, err := edge.New(cfgLoaded, "")
	if err != nil {
		t.Fatalf("edge.New loaded: %v", err)
	}
	checkLegacy(t, "config.Load", edgeLoaded)

	// A legacy provider that names itself still exposes its provider account.
	namedCfg := &config.Config{
		ID: "old", KeyID: "old", SessionSalt: testSalt,
		Provider:       config.Provider{Name: "opencode-go", BaseURL: "http://127.0.0.1:1", SessionHeader: "X-Session-Id"},
		KeyFile:        key,
		ClientIdentity: config.ClientIdentity{Mode: "off"},
	}
	namedEdge, err := edge.New(namedCfg, "")
	if err != nil {
		t.Fatalf("named edge.New: %v", err)
	}
	if !namedEdge.HasProvidersList() || len(namedEdge.StatusProviders()) != 1 || namedEdge.StatusProviders()[0].Name != "opencode-go" {
		t.Fatalf("named legacy provider not exposed: list=%v statuses=%+v", namedEdge.HasProvidersList(), namedEdge.StatusProviders())
	}
}

// F5: node-reported blocked/unusable OpenDesign provider status is unavailable
// on the hub even when the shared block state has no record.
func TestOpenDesignBlockedProviderStatusUnavailable(t *testing.T) {
	now := time.Now()
	h := newProviderTestHub(now, nil)
	cases := []struct {
		name   string
		raw    string
		reason string
	}{
		{
			name:   "blocked reason",
			raw:    `[{"name":"open-design","usable":false,"blocked":true,"reason":"open_design_blocked","fresh":true,"headroom":0,"cooling":false,"weeklyFull":false}]`,
			reason: "open-design blocked",
		},
		{
			name:   "blocked flag",
			raw:    `[{"name":"open-design","usable":false,"blocked":true,"fresh":true,"headroom":0,"cooling":false,"weeklyFull":false}]`,
			reason: "open-design blocked",
		},
		{
			name:   "usable false",
			raw:    `[{"name":"open-design","usable":false,"fresh":true,"headroom":0,"cooling":false,"weeklyFull":false}]`,
			reason: "unavailable",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			provs := decodeProviderStatuses(json.RawMessage(tc.raw))
			if len(provs) != 1 {
				t.Fatalf("decode = %+v", provs)
			}
			if tc.name != "usable false" && !provs[0].Blocked {
				t.Fatalf("decoded blocked field is false: %+v", provs[0])
			}
			e := statusEntry{
				s:          health.Status{MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.95, At: now},
				key:        "laptop",
				role:       config.KindNode,
				serveLocal: true,
				at:         time.Now(),
				providers:  provs,
			}
			accts := h.accountsForEntry("laptop", e, now)
			if len(accts) != 1 || !accts[0].IsOpenDesign || accts[0].Usable || accts[0].Reason != tc.reason {
				t.Fatalf("accounts = %+v; want unavailable %q", accts, tc.reason)
			}
		})
	}

	localBlocked := providerEntriesFromStatuses([]status.ProviderStatus{{
		Name: "open-design", Usable: false, Blocked: true, Reason: "open_design_blocked",
	}})
	if len(localBlocked) != 1 || !localBlocked[0].Blocked {
		t.Fatalf("status conversion lost blocked: %+v", localBlocked)
	}
	e := statusEntry{
		s:          health.Status{MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.95, At: now},
		key:        "laptop",
		role:       config.KindNode,
		serveLocal: true,
		at:         time.Now(),
		providers:  localBlocked,
	}
	accts := h.accountsForEntry("laptop", e, now)
	if len(accts) != 1 || accts[0].Usable || accts[0].Reason != "open-design blocked" {
		t.Fatalf("local blocked status accounts = %+v", accts)
	}
}

// F6: the control tick timeout and probe claim lease cover a configured probe
// timeout longer than the fixed 20s/30s bases.
func TestProviderControlTimeoutCoversConfiguredProbeTimeout(t *testing.T) {
	cfg := &config.Config{OpenDesignProbeTimeoutSeconds: 30}
	hub := &Hub{ProbeTimeout: cfg.OpenDesignProbeTimeoutDuration() + 3*time.Second}
	if got := hub.providerControlTickTimeout(); got <= 30*time.Second || got < hub.ProbeTimeout {
		t.Fatalf("tick timeout = %s; want > configured 30s and >= %s", got, hub.ProbeTimeout)
	}
	if got := hub.probeClaimLeaseValue(); got <= hub.ProbeTimeout {
		t.Fatalf("claim lease = %s; want > probe timeout %s", got, hub.ProbeTimeout)
	}
	short := &Hub{ProbeTimeout: 12 * time.Second}
	if got := short.providerControlTickTimeout(); got != 20*time.Second {
		t.Fatalf("short tick timeout = %s; want 20s floor", got)
	}
	if got := short.probeClaimLeaseValue(); got < 30*time.Second {
		t.Fatalf("short claim lease = %s; want 30s floor", got)
	}
}

// F7: a move off the hub's own provider account resolves the old pace from the
// placement's self provider status instead of reporting old status unavailable.
func TestHubSelfProviderMoveResolvesOldPace(t *testing.T) {
	logs := captureLog(t)
	now := time.Now()
	h := newProviderTestHub(now, func() float64 { return 0 })
	keyFile := writeProviderKey(t, t.TempDir(), "go.key", "hub-key")
	h.edge = testProviderEdge(t, "hub-a", []config.Provider{{
		Name: "opencode-go", BaseURL: "http://127.0.0.1:1", SessionHeader: "X-Opencode-Session",
		AuthHeader: "Authorization", AuthScheme: "Bearer", KeyFile: keyFile, Model: "go-model",
	}})
	h.edge.SetProviderUsage("opencode-go", meter.Snapshot{
		Monthly:   meter.Window{Percent: 5, ResetsAt: now.Add(10 * 24 * time.Hour)},
		FetchedAt: now,
	}, nil)
	p, ok := h.selectNode(context.Background(), "", "sess-f7", "conv-f7")
	if !ok {
		t.Fatal("selectNode failed")
	}
	if !p.SelfOK || len(p.Self.providers) == 0 {
		t.Fatalf("hub did not read its own provider status: %+v", p.Self)
	}
	expected := -1.0
	for _, acct := range h.accountsForEntry("", p.Self, now) {
		if acct.Provider == "opencode-go" {
			expected = health.Pace(acct.Status, h.targetPct, now)
		}
	}
	if expected < 0 {
		t.Fatal("hub self provider account not found")
	}
	oldName, oldPace, summary := h.logNodeMove("sess-f7", "conv-f7", "hub-a/opencode-go", true, -1, p, "serving account moved")
	if oldName != "hub-a/opencode-go" || oldPace != expected {
		t.Fatalf("old side = %q pace=%v; want hub-a/opencode-go pace=%v", oldName, oldPace, expected)
	}
	if summary.OldPace == nil || *summary.OldPace != expected {
		t.Fatalf("summary OldPace = %v; want %v", summary.OldPace, expected)
	}
	if strings.Contains(logs.String(), "old status unavailable") {
		t.Fatalf("move reported old status unavailable: %s", logs.String())
	}
}

const blockedLocalMoveBody = `{"model":"client-model","messages":[{"role":"user","content":"PRIVATE PREFIX"},{"role":"user","content":"two"},{"role":"user","content":"three"},{"role":"user","content":"four"},{"role":"user","content":"five"},{"role":"user","content":"six"}]}`

// F8: after a local OpenDesign 429, the same request may transparently retry
// OpenCode, and the next turn must go through hub placement so the blocked
// account is not kept. Because the switch is caused by a rate limit it is
// forwarded raw: no summary, and the conversation stays on the new account.
func TestBlockedLocalOpenDesignSessionMovesThroughHubWithSummary(t *testing.T) {
	logs := captureLog(t)
	var calls int32
	comp := countingCompactor(t, &calls)
	r := newMPLaptopRigWithCompactor(t, 0.99, 0.90, nil, comp)
	journalPath := filepath.Join(t.TempDir(), "placement.jsonl")
	r.hub.hub.PlacementJournal = OpenHubPlacementJournal(journalPath, r.hub.id, testSalt)
	r.hub.hub.Rnd = func() float64 { return 0 } // 90% OpenDesign branch
	r.nodeEdge.SetOpenDesignBlockReporter(func(provider string, at time.Time) {
		r.router.ReportOpenDesignBlock(provider, at)
	})
	const sessionID = "sess-f8"
	first := r.do(sessionID, blockedLocalMoveBody)
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("first turn = %d %q", first.Code, first.Body.String())
	}
	if r.od.count() != 1 || r.oc.count() != 0 {
		t.Fatalf("first turn accounts od=%d oc=%d; want 1/0", r.od.count(), r.oc.count())
	}
	journalKey := movedKey(sessionID, sessionID)
	oldDigest := r.hub.hub.PlacementJournal.account("laptop", r.nodeEdge.AccountFingerprint(), "open-design")
	if entry, found := r.hub.hub.PlacementJournal.lookup(journalKey); !found || entry.account != oldDigest {
		t.Fatalf("first journal entry = %+v found=%v; want %q", entry, found, oldDigest)
	}

	r.od.set(http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"}}`)
	second := r.do(sessionID, blockedLocalMoveBody)
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("429 transparent retry = %d %q", second.Code, second.Body.String())
	}
	if r.od.count() != 2 || r.oc.count() != 1 {
		t.Fatalf("second turn accounts od=%d oc=%d; want 2/1", r.od.count(), r.oc.count())
	}
	eventually(t, func() bool {
		st := r.hub.hub.ProviderStateSnapshot()
		return len(st) == 1 && st[0].Blocked
	})
	r.hub.hub.mu.Lock()
	affAfterRetry := r.hub.hub.affinity[sessionID]
	r.hub.hub.mu.Unlock()
	if affAfterRetry != "laptop/open-design" {
		t.Fatalf("same-request retry changed hub affinity to %q; want laptop/open-design", affAfterRetry)
	}

	third := r.do(sessionID, blockedLocalMoveBody)
	if third.Code != http.StatusOK {
		t.Fatalf("third turn status = %d body=%q; want a raw moved 200", third.Code, third.Body.String())
	}
	if third.Body.String() == `{"provider":"opencode-go"}` {
		t.Fatalf("third turn was served raw by local opencode-go: %q", third.Body.String())
	}
	if r.od.count() != 2 || r.oc.count() != 1 {
		t.Fatalf("third turn contacted local providers: od=%d oc=%d; want 2/1", r.od.count(), r.oc.count())
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("rate-limit switch ran the compactor %d times; want 0", got)
	}
	select {
	case body := <-r.hub.up.bodies:
		if string(body) != blockedLocalMoveBody {
			t.Fatalf("new account body = %s; want the raw conversation", body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("new account upstream did not receive the moved request")
	}
	logText := logs.String()
	for _, want := range []string{
		"move laptop/open-design -> hub-a",
	} {
		if !strings.Contains(logText, want) {
			t.Fatalf("logs missing %q: %s", want, logText)
		}
	}
	r.hub.hub.mu.Lock()
	aff := r.hub.hub.affinity[sessionID]
	r.hub.hub.mu.Unlock()
	if aff != "" {
		t.Fatalf("hub affinity after move = %q; want hub self", aff)
	}
	if entry, found := r.hub.hub.PlacementJournal.lookup(journalKey); !found || entry.account == oldDigest {
		t.Fatalf("journal after move = %+v found=%v; want moved off old OpenDesign account", entry, found)
	}
	routerRec, _ := r.router.snapshot(sessionID)
	if routerRec.ServingKey != "hub-a" || routerRec.OwnerHub != "hub-a" || routerRec.Served[sessionID] != "hub-a" {
		t.Fatalf("router record after move = %+v; want hub-a", routerRec)
	}
}

// F8 refusal path: with no summariser configured, the next turn after a local
// OpenDesign block is a rate-limit switch, so the hub forwards the conversation
// raw to the alternate account instead of refusing it or running a summary.
func TestBlockedLocalOpenDesignSessionWithoutCompactorRefuses(t *testing.T) {
	_ = captureLog(t)
	r := newMPLaptopRig(t, 0.99, 0.90, nil)
	r.hub.hub.Rnd = func() float64 { return 0 }
	r.nodeEdge.SetOpenDesignBlockReporter(func(provider string, at time.Time) {
		r.router.ReportOpenDesignBlock(provider, at)
	})
	const sessionID = "sess-f8-refuse"
	first := r.do(sessionID, blockedLocalMoveBody)
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("first turn = %d %q", first.Code, first.Body.String())
	}
	r.od.set(http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"}}`)
	second := r.do(sessionID, blockedLocalMoveBody)
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("429 transparent retry = %d %q", second.Code, second.Body.String())
	}
	eventually(t, func() bool {
		st := r.hub.hub.ProviderStateSnapshot()
		return len(st) == 1 && st[0].Blocked
	})
	third := r.do(sessionID, blockedLocalMoveBody)
	if third.Code != http.StatusOK {
		t.Fatalf("third turn without compactor = %d %q; want a raw 200", third.Code, third.Body.String())
	}
	if r.od.count() != 2 || r.oc.count() != 1 {
		t.Fatalf("raw switched turn contacted local providers: od=%d oc=%d; want 2/1", r.od.count(), r.oc.count())
	}
	select {
	case body := <-r.hub.up.bodies:
		if string(body) != blockedLocalMoveBody {
			t.Fatalf("upstream body without compactor = %s; want the raw conversation", body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the alternate account did not receive the raw conversation")
	}
}
