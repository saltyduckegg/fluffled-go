package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

func newSeededRnd(seed uint64) func() float64 {
	return func() float64 {
		seed = seed*6364136223846793005 + 1442695040888963407
		return float64(seed>>11%1_000_000) / 1_000_000
	}
}

func writeProviderKey(t *testing.T, dir, name, value string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(value+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func testProviderEdge(t *testing.T, id string, providers []config.Provider) *edge.Edge {
	t.Helper()
	cfg := &config.Config{
		ID:             id,
		KeyID:          id,
		SessionSalt:    testSalt,
		Providers:      providers,
		ClientIdentity: config.ClientIdentity{Mode: "off"},
	}
	e, err := edge.New(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func providerStatusHandler(id, role, key string, pct, headroom float64, providers []providerStatusEntry) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		list := make([]map[string]any, 0, len(providers))
		for i, p := range providers {
			reset := p.ResetAt
			if reset.IsZero() {
				reset = time.Now().Add(8 * 24 * time.Hour)
			}
			list = append(list, map[string]any{
				"name":       p.Name,
				"order":      i + 1,
				"usable":     p.Usable,
				"cooling":    p.Cooling,
				"weeklyFull": p.WeeklyFull,
				"headroom":   p.Headroom,
				"reason":     p.Reason,
				"fresh":      true,
				"windows": map[string]any{
					"monthly": map[string]any{
						"percent":  int(math.Round(p.MonthlyPct * 100)),
						"resetsAt": reset,
					},
				},
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":         id,
			"role":       role,
			"key":        key,
			"ok":         true,
			"draining":   false,
			"headroom":   headroom,
			"serveLocal": true,
			"windows": map[string]any{
				"monthly": map[string]any{
					"percent":  int(math.Round(pct * 100)),
					"resetsAt": time.Now().Add(8 * 24 * time.Hour),
				},
			},
			"providers": list,
		})
	})
}

type recReq struct {
	path   string
	auth   string
	header http.Header
	body   []byte
}

type recUpstream struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []recReq
	code int32
	body string
}

func newRecUpstream(t *testing.T, code int, body string) *recUpstream {
	t.Helper()
	u := &recUpstream{code: int32(code), body: body}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		u.mu.Lock()
		u.reqs = append(u.reqs, recReq{path: r.URL.Path, auth: r.Header.Get("Authorization"), header: r.Header.Clone(), body: b})
		c, rb := int(atomic.LoadInt32(&u.code)), u.body
		u.mu.Unlock()
		w.WriteHeader(c)
		_, _ = io.WriteString(w, rb)
	}))
	t.Cleanup(u.srv.Close)
	return u
}

func (u *recUpstream) set(code int, body string) {
	atomic.StoreInt32(&u.code, int32(code))
	u.mu.Lock()
	u.body = body
	u.mu.Unlock()
}

func (u *recUpstream) requests() []recReq {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make([]recReq, len(u.reqs))
	copy(out, u.reqs)
	return out
}

func (u *recUpstream) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.reqs)
}

func laptopProviderStatuses(now time.Time) []providerStatusEntry {
	return []providerStatusEntry{
		{
			Name: "open-design", Usable: false, WeeklyFull: true, Headroom: 0,
			MonthlyPct: 0, ResetAt: now.Add(5 * 24 * time.Hour), Reason: "weekly_full",
		},
		{
			Name: "opencode-go", Usable: true, Headroom: 0.80,
			MonthlyPct: 0.10, ResetAt: now.Add(10 * 24 * time.Hour),
		},
	}
}

func newProviderTestHub(now time.Time, rnd func() float64) *Hub {
	h := &Hub{
		ID:        "hub-a",
		KeyID:     "hub-a",
		targetPct: 0.90,
		Rnd:       rnd,
		status: func(context.Context) (health.Status, bool) {
			return health.Status{
				MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour),
				Headroom: 0.95, At: now,
			}, true
		},
		priority:  []string{"laptop", "hub-b", "node-c"},
		affinity:  map[string]string{},
		tokens:    map[string]string{},
		peers:     map[string]config.Peer{},
		links:     map[string]*link{},
		bySession: map[*tunnel.Session]string{},
		kinds:     map[*tunnel.Session]string{},
		keyIDs:    map[string]string{},
		saltFPs:   map[string]string{},
		epochs:    map[string]epochRecord{},
		moved:     map[string]bool{},
		cached: map[string]statusEntry{
			"laptop": {
				s: health.Status{
					MonthlyPct: 0.10, ResetAt: now.Add(10 * 24 * time.Hour),
					Headroom: 0.80, At: now,
				},
				key: "laptop", role: config.KindNode, serveLocal: true, at: time.Now(),
				providers: laptopProviderStatuses(now),
			},
			"hub-b": {
				s: health.Status{
					MonthlyPct: 0.20, ResetAt: now.Add(5 * 24 * time.Hour),
					Headroom: 0.85, At: now,
				},
				key: "hub-b", role: config.KindHub, serveLocal: true, at: time.Now(),
			},
			"node-c": {
				s: health.Status{
					MonthlyPct: 0.30, ResetAt: now.Add(12 * 24 * time.Hour),
					Headroom: 0.70, At: now,
				},
				key: "node-c", role: config.KindNode, serveLocal: true, at: time.Now(),
			},
		},
	}
	h.Now = func() time.Time { return now }
	return h
}

// TestHubProviderAccountCandidates verifies each provider deployment is its
// own placement account, discovered from /status providers[], while a legacy
// status without providers[] stays one node-level account without a hint.
func TestHubProviderAccountCandidates(t *testing.T) {
	now := time.Now()
	keyFile := writeProviderKey(t, t.TempDir(), "go.key", "hub-key")
	a := newHubRig(t, "hub-a", 0.50, 0.90, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
		{ID: "node-c", Kind: config.KindNode, Token: "nca"},
		{ID: "old", Kind: config.KindNode, Token: "olda"},
		{ID: "hub-b", Kind: config.KindHub, Token: "ba"},
	}, nil)
	a.hub.edge = testProviderEdge(t, "hub-a", []config.Provider{{
		Name: "opencode-go", BaseURL: "http://127.0.0.1:1", SessionHeader: "X-Opencode-Session",
		AuthHeader: "Authorization", AuthScheme: "Bearer", KeyFile: keyFile, Model: "go-model",
	}})
	a.hub.cached["hub-b"] = statusEntry{
		s:   health.Status{MonthlyPct: 0.2, ResetAt: now.Add(6 * 24 * time.Hour), Headroom: 0.8, At: now},
		key: "hub-b", role: config.KindHub, serveLocal: true, at: time.Now(),
		providers: []providerStatusEntry{{
			Name: "opencode-go", Usable: true, Headroom: 0.8,
			MonthlyPct: 0.2, ResetAt: now.Add(6 * 24 * time.Hour),
		}},
	}
	laptopStatus := providerStatusHandler("laptop", config.KindNode, "laptop-key", 0.5, 0.5, laptopProviderStatuses(now))
	nodeCStatus := providerStatusHandler("node-c", config.KindNode, "node-c-key", 0.5, 0.5, []providerStatusEntry{{
		Name: "opencode-go", Usable: true, Headroom: 0.6,
		MonthlyPct: 0.4, ResetAt: now.Add(9 * 24 * time.Hour),
	}})
	oldStatus := identityStatusHandler("old", config.KindNode, "old-key", 0.5, 0.5, nil)
	// startHubSession serves /status directly on the tunnel.
	ls := startHubSession(t, a.hub, "laptop", "la", laptopStatus)
	defer ls.Close()
	ns := startHubSession(t, a.hub, "node-c", "nca", nodeCStatus)
	defer ns.Close()
	os := startHubSession(t, a.hub, "old", "olda", oldStatus)
	defer os.Close()

	a.hub.Rnd = func() float64 { return 0 }
	p, ok := a.hub.selectNode(context.Background(), "", "sess-cand", "conv-cand")
	if !ok {
		t.Fatal("selectNode refused with usable provider accounts")
	}
	got := map[string]placementNode{}
	for _, c := range p.Candidates {
		got[c.ID] = c
	}
	for _, want := range []string{
		"laptop/open-design", "laptop/opencode-go",
		"hub-a/opencode-go", "hub-b/opencode-go", "node-c/opencode-go",
	} {
		if _, ok := got[want]; !ok {
			t.Fatalf("candidates missing %q: %+v", want, p.Candidates)
		}
	}
	if got["laptop/open-design"].Provider != "open-design" || got["laptop/open-design"].Hint != "open-design" {
		t.Fatalf("laptop/open-design candidate = %+v", got["laptop/open-design"])
	}
	if got["laptop/opencode-go"].Provider != "opencode-go" || got["laptop/opencode-go"].Hint != "opencode-go" {
		t.Fatalf("laptop/opencode-go candidate = %+v", got["laptop/opencode-go"])
	}
	if got["laptop/open-design"].ID == got["laptop/opencode-go"].ID {
		t.Fatal("laptop providers did not get distinct candidate ids")
	}
	if legacy, ok := got["old"]; !ok || legacy.Provider != "" || legacy.Hint != "" {
		t.Fatalf("legacy node candidate = %+v ok=%v; want one account with no provider hint", legacy, ok)
	}
}

// TestProviderPlacementTimeShareDistribution verifies the explicit Beijing
// time-share rule in peak and off-peak windows, that OpenDesign ignores its
// pace/headroom/weekly-full snapshot, and that the non-OpenDesign branch uses
// the unchanged pace-weighted draw over all non-OpenDesign accounts.
func TestProviderPlacementTimeShareDistribution(t *testing.T) {
	cases := []struct {
		name      string
		now       time.Time
		wantShare float64
		wantPct   string
		wantWin   string
	}{
		{"off-peak 20:00 Beijing", time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC), 0.50, "50%", placementWindowOffPeak},
		{"peak 10:00 Beijing", time.Date(2026, 12, 15, 2, 0, 0, 0, time.UTC), 0.95, "95%", placementWindowPeak},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := tc.now
			logs := captureLog(t)
			h := newProviderTestHub(now, newSeededRnd(42))
			const draws = 5000
			counts := map[string]int{}
			for i := 0; i < draws; i++ {
				p, ok := h.selectNode(context.Background(), "", fmt.Sprintf("s%d", i), fmt.Sprintf("c%d", i))
				if !ok {
					t.Fatalf("selectNode %d refused", i)
				}
				counts[p.Account]++
			}
			odShare := float64(counts["laptop/open-design"]) / draws
			if math.Abs(odShare-tc.wantShare) > 0.03 {
				t.Fatalf("OpenDesign share = %.3f (counts %v); want ~%.2f", odShare, counts, tc.wantShare)
			}
			for id := range counts {
				switch id {
				case "laptop/open-design", "laptop/opencode-go", "hub-a", "hub-b", "node-c":
				default:
					t.Fatalf("unexpected placement account %q in counts %v", id, counts)
				}
			}

			// The OpenDesign selection log and status state the explicit
			// time-share rule, share/window, target account and provider hint.
			h.Rnd = func() float64 { return 0 }
			p, ok := h.selectNode(context.Background(), "", "sess-rule", "conv-rule")
			if !ok || p.Account != "laptop/open-design" || p.Provider != "open-design" || p.Rule != placementRuleOpenDesign {
				t.Fatalf("OpenDesign selection = %+v ok=%v", p, ok)
			}
			if p.Window != tc.wantWin || p.OpenDesignShare != tc.wantShare {
				t.Fatalf("time-share decision = share %v window %q; want %.2f %q", p.OpenDesignShare, p.Window, tc.wantShare, tc.wantWin)
			}
			ps := h.PlacementStatus()
			if ps == nil || ps.Rule != placementRuleOpenDesign || ps.ProviderAccount != "laptop/open-design" ||
				ps.ProviderHint != "open-design" || !strings.Contains(ps.Reason, "share="+tc.wantPct) ||
				!strings.Contains(ps.Reason, "window="+tc.wantWin) {
				t.Fatalf("placement status = %+v", ps)
			}
			for _, want := range []string{"rule=time-share", "branch=open-design", "laptop/open-design",
				"provider=open-design", "hint=open-design", "share=" + tc.wantPct, "window=" + tc.wantWin} {
				if !strings.Contains(logs.String(), want) {
					t.Fatalf("placement logs missing %q: %s", want, logs.String())
				}
			}

			// Conditional on the non-OpenDesign branch, the draw follows the
			// original pace weights across every non-OpenDesign account and
			// never selects OpenDesign.
			nonCalls := 0
			pickRnd := newSeededRnd(7)
			h.Rnd = func() float64 {
				if nonCalls%2 == 0 {
					nonCalls++
					return 0.999999 // force the non-OpenDesign branch in both windows
				}
				nonCalls++
				return pickRnd()
			}
			var expectedCands []placementCandidate
			for _, id := range []string{"", "laptop", "hub-b", "node-c"} {
				e, ok := h.entryOf(context.Background(), id)
				if !ok {
					t.Fatalf("entryOf(%q) missing", id)
				}
				for _, acct := range h.accountsForEntry(id, e, now) {
					if acct.IsOpenDesign {
						continue
					}
					expectedCands = append(expectedCands, placementCandidate{ID: acct.AccountID, Status: acct.Status, Known: true})
				}
			}
			assignPlacementWeights(expectedCands, h.targetPct, now)
			totalWeight := 0.0
			for _, c := range expectedCands {
				totalWeight += c.Weight
			}
			expectedShare := map[string]float64{}
			for _, c := range expectedCands {
				expectedShare[c.ID] = c.Weight / totalWeight
			}
			nonCounts := map[string]int{}
			for i := 0; i < draws; i++ {
				p, ok := h.selectNode(context.Background(), "", fmt.Sprintf("ns%d", i), fmt.Sprintf("nc%d", i))
				if !ok {
					t.Fatalf("non-OD selectNode %d refused", i)
				}
				if p.Provider == openDesignProviderName {
					t.Fatalf("OpenDesign appeared in the non-OpenDesign branch: %+v", p)
				}
				if p.Rule != placementRuleOpenDesign || p.Branch != placementBranchNonOpenDesign {
					t.Fatalf("non-OD branch decision = %+v", p)
				}
				nonCounts[p.Account]++
			}
			for _, id := range []string{"laptop/opencode-go", "hub-a", "hub-b", "node-c"} {
				if nonCounts[id] == 0 {
					t.Fatalf("non-OD account %q was never selected in the non-OpenDesign pool: %v", id, nonCounts)
				}
				gotShare := float64(nonCounts[id]) / draws
				if math.Abs(gotShare-expectedShare[id]) > 0.03 {
					t.Fatalf("%s conditional share = %.3f; want %.3f (counts %v)", id, gotShare, expectedShare[id], nonCounts)
				}
			}
			if nonCounts["laptop/open-design"] != 0 {
				t.Fatalf("OpenDesign selected in non-open-design branch: %v", nonCounts)
			}
		})
	}
}

// TestProviderPlacementBlockedOpenDesignFallsBackToOriginalPool verifies a
// blocked OpenDesign is excluded and placement becomes 100% the unchanged
// original non-OpenDesign pool, and refuses when that pool is also unusable.
func TestProviderPlacementBlockedOpenDesignFallsBackToOriginalPool(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	_ = captureLog(t)
	h := newProviderTestHub(now, newSeededRnd(99))
	h.RecordOpenDesignBlock("laptop/open-design", now)
	states := h.ProviderStateSnapshot()
	if len(states) != 1 || !states[0].Blocked || !states[0].BlockedUntil.Equal(now.Add(5*time.Hour)) {
		t.Fatalf("blocked state = %+v", states)
	}
	var expectedCands []placementCandidate
	for _, id := range []string{"", "laptop", "hub-b", "node-c"} {
		e, ok := h.entryOf(context.Background(), id)
		if !ok {
			t.Fatalf("entryOf(%q) missing", id)
		}
		for _, acct := range h.accountsForEntry(id, e, now) {
			if acct.IsOpenDesign {
				if acct.Usable {
					t.Fatal("blocked OpenDesign account is still usable")
				}
				continue
			}
			expectedCands = append(expectedCands, placementCandidate{ID: acct.AccountID, Status: acct.Status, Known: true})
		}
	}
	assignPlacementWeights(expectedCands, h.targetPct, now)
	totalWeight := 0.0
	for _, c := range expectedCands {
		totalWeight += c.Weight
	}
	expectedShare := map[string]float64{}
	for _, c := range expectedCands {
		expectedShare[c.ID] = c.Weight / totalWeight
	}
	const draws = 5000
	rnd := newSeededRnd(1234)
	h.Rnd = rnd
	counts := map[string]int{}
	for i := 0; i < draws; i++ {
		p, ok := h.selectNode(context.Background(), "", fmt.Sprintf("bs%d", i), fmt.Sprintf("bc%d", i))
		if !ok {
			t.Fatalf("blocked fallback selectNode %d refused", i)
		}
		if p.Provider == openDesignProviderName {
			t.Fatalf("blocked OpenDesign was selected: %+v", p)
		}
		if p.Rule != placementRuleOriginal {
			t.Fatalf("blocked fallback rule = %q; want original", p.Rule)
		}
		counts[p.Account]++
	}
	for _, id := range []string{"laptop/opencode-go", "hub-a", "hub-b", "node-c"} {
		if counts[id] == 0 {
			t.Fatalf("account %q never selected during block: %v", id, counts)
		}
		gotShare := float64(counts[id]) / draws
		if math.Abs(gotShare-expectedShare[id]) > 0.03 {
			t.Fatalf("%s blocked-fallback share = %.3f; want %.3f (counts %v)", id, gotShare, expectedShare[id], counts)
		}
	}

	// All non-OpenDesign accounts unusable while OpenDesign is blocked: the
	// placement refuses.
	low := health.Status{MonthlyPct: 0.99, ResetAt: now.Add(5 * 24 * time.Hour), Headroom: 0.01, At: now}
	h2 := newProviderTestHub(now, func() float64 { return 0 })
	h2.RecordOpenDesignBlock("laptop/open-design", now)
	h2.status = func(context.Context) (health.Status, bool) { return low, true }
	for id, e := range h2.cached {
		e.s = low
		for i := range e.providers {
			e.providers[i].Headroom = 0.01
			e.providers[i].MonthlyPct = 0.99
		}
		h2.cached[id] = e
	}
	if p, ok := h2.selectNode(context.Background(), "", "none", "none"); ok {
		t.Fatalf("selectNode succeeded with every account unusable: %+v", p)
	}
}

// TestProviderPlacementNoOpenDesignUsesOriginalPool verifies that a topology
// without an OpenDesign candidate behaves as the original pace placement.
func TestProviderPlacementNoOpenDesignUsesOriginalPool(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	_ = captureLog(t)
	h := newProviderTestHub(now, newSeededRnd(5))
	le := h.cached["laptop"]
	le.providers = []providerStatusEntry{{
		Name: "opencode-go", Usable: true, Headroom: 0.8,
		MonthlyPct: 0.1, ResetAt: now.Add(10 * 24 * time.Hour),
	}}
	h.cached["laptop"] = le
	counts := map[string]int{}
	for i := 0; i < 2000; i++ {
		p, ok := h.selectNode(context.Background(), "", fmt.Sprintf("os%d", i), fmt.Sprintf("oc%d", i))
		if !ok || p.Provider == openDesignProviderName {
			t.Fatalf("no-OpenDesign placement = %+v ok=%v", p, ok)
		}
		if p.Rule != placementRuleOriginal {
			t.Fatalf("no-OpenDesign rule = %q; want original", p.Rule)
		}
		counts[p.Account]++
	}
	for _, id := range []string{"laptop/opencode-go", "hub-a", "hub-b", "node-c"} {
		if counts[id] == 0 {
			t.Fatalf("account %q never selected without OpenDesign: %v", id, counts)
		}
	}
}

// TestProviderAccountJournalIdentity verifies provider accounts on one node
// have distinct placement journal identities: moving between them is a move
// that must be summarized, while staying on the same account is allowed.
func TestProviderAccountJournalIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "placement.jsonl")
	j := OpenHubPlacementJournal(path, "hub-a", testSalt)
	fp := newEdge(t, "laptop", "http://laptop.test").AccountFingerprint()
	if j.account("laptop", fp, "open-design") == j.account("laptop", fp, "opencode-go") {
		t.Fatal("provider accounts share one journal account digest")
	}
	if _, err := j.reserve("conv", "laptop", fp, false, true, false, "open-design"); err != nil {
		t.Fatal(err)
	}
	if _, err := j.reserve("conv", "laptop", fp, false, false, false, "open-design"); err != nil {
		t.Fatalf("same provider account refused: %v", err)
	}
	if _, err := j.reserve("conv", "laptop", fp, false, false, false, "opencode-go"); err == nil {
		t.Fatal("moving between provider accounts without a summarized move was allowed")
	}
	if _, err := j.reserve("conv", "laptop", fp, true, false, false, "opencode-go"); err != nil {
		t.Fatalf("summarized move between provider accounts refused: %v", err)
	}
	if _, err := j.reserve("conv", "laptop", fp, false, false, false, "opencode-go"); err != nil {
		t.Fatalf("staying on the moved-to provider account refused: %v", err)
	}
}

// TestHubServeLocalProviderHintAndRouterConsumption verifies a hub selecting
// laptop/opencode-go while OpenDesign is usable answers serve-local with the
// provider hint and the entry router forwards that hint to its edge.
func TestHubServeLocalProviderHintAndRouterConsumption(t *testing.T) {
	logs := captureLog(t)
	now := time.Now()
	h := newProviderTestHub(now, func() float64 { return 0.95 })
	// Give this hub's own account almost no pace so laptop/opencode-go is the
	// heaviest non-OpenDesign account in the 10% branch.
	h.status = func(context.Context) (health.Status, bool) {
		return health.Status{MonthlyPct: 0.85, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.95, At: now}, true
	}
	calls := 0
	h.Rnd = func() float64 {
		calls++
		if calls == 1 {
			return 0.95
		}
		return 0
	}
	// Make laptop/opencode-go the heaviest non-OpenDesign account.
	le := h.cached["laptop"]
	le.providers[1].MonthlyPct = 0.01
	le.providers[1].ResetAt = now.Add(30 * 24 * time.Hour)
	h.cached["laptop"] = le
	for _, id := range []string{"hub-b", "node-c"} {
		e := h.cached[id]
		e.s.MonthlyPct = 0.85
		e.s.ResetAt = now.Add(30 * 24 * time.Hour)
		h.cached[id] = e
	}
	h.edge = newEdge(t, "hub-a", "http://127.0.0.1:1")
	sess := &tunnel.Session{}
	h.bySession = map[*tunnel.Session]string{sess: "laptop"}
	h.kinds = map[*tunnel.Session]string{sess: config.KindNode}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("X-Opencode-Session", "s-provider-hint")
	req.Header.Set(edge.HeaderWantPlacement, "1")
	rec := httptest.NewRecorder()
	h.route(rec, req, sess)
	if rec.Code != http.StatusConflict {
		t.Fatalf("serve-local status = %d body=%q; want 409", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(edge.HeaderServeLocal) != "1" || rec.Header().Get(edge.HeaderProviderHint) != "opencode-go" {
		t.Fatalf("serve-local headers = %v; want provider hint opencode-go", rec.Header())
	}
	summary, ok := decodePlacement(rec.Header().Get(edge.HeaderPlacement))
	if !ok {
		t.Fatalf("missing placement summary: %v", rec.Header())
	}
	if summary.Selected.ID != "laptop/opencode-go" || summary.Selected.Provider != "opencode-go" ||
		summary.Selected.Hint != "opencode-go" {
		t.Fatalf("placement summary selected = %+v", summary.Selected)
	}
	if !strings.Contains(summary.Reason, "rule=time-share") || !strings.Contains(summary.Reason, "provider=opencode-go") ||
		!strings.Contains(summary.Reason, "window=off-peak") {
		t.Fatalf("placement summary reason = %q", summary.Reason)
	}
	for _, want := range []string{"place selected laptop/opencode-go", "provider=opencode-go", "hint=opencode-go", "rule=time-share", "branch=non-open-design", "window=off-peak"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("logs missing %q: %s", want, logs.String())
		}
	}
	h.mu.Lock()
	aff := h.affinity["s-provider-hint"]
	h.mu.Unlock()
	if aff != "laptop/opencode-go" {
		t.Fatalf("affinity = %q; want laptop/opencode-go", aff)
	}

	// The entry router consumes the serve-local answer, keeps the provider
	// hint on the request for its local edge and records the provider account.
	r := NewNodeRouter("laptop", []*HubLink{{
		ID: "hub-a", Healthy: true,
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			hdr := http.Header{}
			for k, vv := range rec.Header() {
				hdr[k] = append([]string(nil), vv...)
			}
			return &http.Response{StatusCode: http.StatusConflict, Header: hdr, Body: io.NopCloser(strings.NewReader(""))}, nil
		}),
	}}, 0.90, health.DefaultPolicy(), func(context.Context) (health.Status, bool) { return statusAt(0.1, 0.9), true })
	r.SessionHeader = "X-Opencode-Session"
	r.store("s-provider-hint", &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1})
	nreq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	nreq.Header.Set("X-Opencode-Session", "s-provider-hint")
	if r.Forward(httptest.NewRecorder(), nreq, []byte(`{}`), "hub-a") {
		t.Fatal("Forward handled a serve-local answer instead of returning to the edge")
	}
	if got := nreq.Header.Get(edge.HeaderProviderHint); got != "opencode-go" {
		t.Fatalf("local request provider hint = %q; want opencode-go", got)
	}
	recState, ok := r.snapshot("s-provider-hint")
	if !ok || recState.ServingKey != "laptop/opencode-go" || recState.Served["s-provider-hint"] != "laptop/opencode-go" {
		t.Fatalf("router record = %+v ok=%v", recState, ok)
	}
}
