package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

func explicitStrategyNows() []struct {
	name string
	now  time.Time
} {
	return []struct {
		name string
		now  time.Time
	}{
		{"peak 10:00 Beijing", time.Date(2026, 12, 15, 2, 0, 0, 0, time.UTC)},
		{"off-peak 20:00 Beijing", time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)},
	}
}

// OpenDesign priority chooses a usable OpenDesign account at every hour and
// under any configured share, never reporting a Beijing share or window.
func TestProviderPlacementExplicitOpenDesignPriority(t *testing.T) {
	for _, tc := range explicitStrategyNows() {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLog(t)
			// A draw of 0.99 selects the non-OpenDesign branch under the
			// default time share at both windows.
			h := newProviderTestHub(tc.now, func() float64 { return 0.99 })
			h.OpenDesignPeakShare = 0.10
			h.OpenDesignOffPeakShare = 0.90
			const draws = 24
			for i := 0; i < draws; i++ {
				p, ok := h.selectNodeFor(context.Background(), "", fmt.Sprintf("od-%d", i), fmt.Sprintf("c-od-%d", i), edge.ModelStrategyOpenDesign)
				if !ok {
					t.Fatalf("draw %d refused", i)
				}
				if p.Account != "laptop/open-design" || p.Provider != "open-design" {
					t.Fatalf("draw %d account = %+v; want laptop/open-design", i, p)
				}
				if p.Rule != placementRuleOpenDesignPriority || p.Branch != placementBranchOpenDesign {
					t.Fatalf("draw %d rule/branch = %q/%q; want %q/%q", i, p.Rule, p.Branch,
						placementRuleOpenDesignPriority, placementBranchOpenDesign)
				}
				if p.OpenDesignShare != 0 || p.Window != "" {
					t.Fatalf("draw %d share/window = %v/%q; want none for an explicit strategy", i, p.OpenDesignShare, p.Window)
				}
				for _, want := range []string{"rule=open-design-priority", "branch=open-design"} {
					if !strings.Contains(p.Reason, want) {
						t.Fatalf("draw %d reason = %q; want %q", i, p.Reason, want)
					}
				}
			}
			ps := h.PlacementStatus()
			if ps == nil || ps.Rule != placementRuleOpenDesignPriority || ps.Branch != placementBranchOpenDesign ||
				ps.ProviderAccount != "laptop/open-design" || !strings.Contains(ps.Reason, "rule=open-design-priority") {
				t.Fatalf("placement status = %+v", ps)
			}
			for _, want := range []string{"rule=open-design-priority", "branch=open-design", "account=laptop/open-design"} {
				if !strings.Contains(logs.String(), want) {
					t.Fatalf("logs missing %q: %s", want, logs.String())
				}
			}
			if strings.Contains(logs.String(), "explicit open-design share") ||
				strings.Contains(logs.String(), "window=peak") || strings.Contains(logs.String(), "window=off-peak") {
				t.Fatalf("explicit strategy logs a Beijing share/window: %s", logs.String())
			}
		})
	}
}

// OpenCode priority chooses a usable OpenCode Go account at every hour, in
// particular where the default draw would select OpenDesign.
func TestProviderPlacementExplicitOpencodePriority(t *testing.T) {
	for _, tc := range explicitStrategyNows() {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLog(t)
			now := tc.now
			h := newProviderTestHub(now, func() float64 { return 0 })
			// The default draw at 0 selects OpenDesign at both windows.
			pDefault, ok := h.selectNode(context.Background(), "", "sess-default-share", "conv-default-share")
			if !ok || pDefault.Account != "laptop/open-design" {
				t.Fatalf("default placement = %+v ok=%v; want laptop/open-design", pDefault, ok)
			}
			// Make laptop/opencode-go the heaviest OpenCode Go account and leave
			// this hub's legacy account and the peers light.
			h.status = func(context.Context) (health.Status, bool) {
				return health.Status{MonthlyPct: 0.85, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.95, At: now}, true
			}
			le := h.cached["laptop"]
			le.providers[1].MonthlyPct = 0.30
			le.providers[1].ResetAt = now.Add(2 * 24 * time.Hour)
			h.cached["laptop"] = le
			for _, id := range []string{"hub-b", "node-c"} {
				e := h.cached[id]
				e.s.MonthlyPct = 0.85
				e.s.ResetAt = now.Add(30 * 24 * time.Hour)
				h.cached[id] = e
			}

			p, ok := h.selectNodeFor(context.Background(), "", "sess-oc-priority", "conv-oc-priority", edge.ModelStrategyOpencode)
			if !ok {
				t.Fatal("opencode priority refused with usable accounts")
			}
			if p.Account != "laptop/opencode-go" || p.Provider != "opencode-go" {
				t.Fatalf("opencode priority account = %+v; want laptop/opencode-go", p)
			}
			if p.Rule != placementRuleOpencodePriority || p.Branch != placementBranchOpencode {
				t.Fatalf("rule/branch = %q/%q; want %q/%q", p.Rule, p.Branch, placementRuleOpencodePriority, placementBranchOpencode)
			}
			if p.OpenDesignShare != 0 || p.Window != "" {
				t.Fatalf("share/window = %v/%q; want none for an explicit strategy", p.OpenDesignShare, p.Window)
			}
			ps := h.PlacementStatus()
			if ps == nil || ps.Rule != placementRuleOpencodePriority || ps.Branch != placementBranchOpencode {
				t.Fatalf("placement status = %+v", ps)
			}
			for _, want := range []string{"rule=opencode-priority", "branch=opencode-go", "account=laptop/opencode-go"} {
				if !strings.Contains(logs.String(), want) {
					t.Fatalf("logs missing %q: %s", want, logs.String())
				}
			}

			// Across seeded draws it never picks an OpenDesign or MiniMax
			// account while an OpenCode Go account is usable.
			h.Rnd = newSeededRnd(11)
			for i := 0; i < 128; i++ {
				p, ok := h.selectNodeFor(context.Background(), "", fmt.Sprintf("oc-%d", i), fmt.Sprintf("c-oc-%d", i), edge.ModelStrategyOpencode)
				if !ok {
					t.Fatalf("draw %d refused", i)
				}
				if opencode, known := accountIsOpencode(p.Account); !known || !opencode {
					t.Fatalf("draw %d chose %q provider=%q; want an OpenCode Go family account", i, p.Account, p.Provider)
				}
			}
		})
	}
}

// When the preferred family is unavailable each explicit strategy falls back to
// the remaining usable accounts by the original pace weights, never selecting an
// unusable preferred account; after probe recovery OpenDesign is selectable
// again, and no usable account refuses exactly as before.
func TestProviderPlacementExplicitStrategyFallback(t *testing.T) {
	for _, tc := range explicitStrategyNows() {
		t.Run(tc.name, func(t *testing.T) {
			now := tc.now
			// OpenDesign blocked: the fallback pool is every non-OpenDesign
			// usable account, and the blocked account is never drawn.
			h := newProviderTestHub(now, newSeededRnd(3))
			laptopEntry := h.cached["laptop"]
			h.RecordOpenDesignBlock("laptop/open-design", now)
			for i := 0; i < 64; i++ {
				p, ok := h.selectNodeFor(context.Background(), "", fmt.Sprintf("odfb-%d", i), fmt.Sprintf("c-odfb-%d", i), edge.ModelStrategyOpenDesign)
				if !ok {
					t.Fatalf("draw %d refused", i)
				}
				if p.Rule != placementRuleOpenDesignPriority || p.Branch != placementBranchFallback {
					t.Fatalf("draw %d rule/branch = %q/%q; want fallback", i, p.Rule, p.Branch)
				}
				if p.Provider == "open-design" || p.Account == "laptop/open-design" {
					t.Fatalf("draw %d selected the blocked OpenDesign account: %+v", i, p)
				}
			}
			// The block expires and a probe succeeds: OpenDesign priority
			// selects the account again.
			h.Now = func() time.Time { return now.Add(5*time.Hour + time.Minute) }
			claim, claimed := h.claimProbe("laptop/open-design", h.Now())
			if !claimed {
				t.Fatal("probe claim refused for the due OpenDesign account")
			}
			h.applyProbeResult(claim, probeOutcome{OK: true, StatusCode: http.StatusOK}, h.Now())
			h.mu.Lock()
			h.cached["laptop"] = laptopEntry
			h.mu.Unlock()
			p, ok := h.selectNodeFor(context.Background(), "", "sess-od-recovered", "conv-od-recovered", edge.ModelStrategyOpenDesign)
			if !ok || p.Account != "laptop/open-design" || p.Branch != placementBranchOpenDesign {
				t.Fatalf("recovered placement = %+v ok=%v; want laptop/open-design", p, ok)
			}

			// OpenCode weekly full and every legacy account unusable: OpenCode
			// priority falls back to the only usable account, the OpenDesign
			// account, at both windows.
			h2 := newProviderTestHub(now, newSeededRnd(5))
			h2.status = func(context.Context) (health.Status, bool) {
				// Headroom at or below the health floor leaves this hub's own
				// legacy account unusable.
				return health.Status{MonthlyPct: 0.85, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.01, At: now}, true
			}
			le := h2.cached["laptop"]
			le.providers[1].Usable = false
			le.providers[1].WeeklyFull = true
			le.providers[1].Reason = "weekly_full"
			h2.cached["laptop"] = le
			for _, id := range []string{"hub-b", "node-c"} {
				e := h2.cached[id]
				e.s.EgressFailed = true
				h2.cached[id] = e
			}
			for i := 0; i < 32; i++ {
				p, ok := h2.selectNodeFor(context.Background(), "", fmt.Sprintf("ocfb-%d", i), fmt.Sprintf("c-ocfb-%d", i), edge.ModelStrategyOpencode)
				if !ok {
					t.Fatalf("opencode fallback draw %d refused", i)
				}
				if p.Rule != placementRuleOpencodePriority || p.Branch != placementBranchFallback {
					t.Fatalf("fallback draw %d rule/branch = %q/%q", i, p.Rule, p.Branch)
				}
				if opencode, known := accountIsOpencode(p.Account); known && opencode {
					t.Fatalf("fallback draw %d selected an OpenCode Go account %q", i, p.Account)
				}
				if p.Provider != "open-design" {
					t.Fatalf("fallback draw %d provider = %q; want the usable OpenDesign account", i, p.Provider)
				}
			}

			// Every account unusable refuses as before, with the stale/egress
			// diagnostics intact. Blocking the OpenDesign account and making
			// every other account unusable leaves no candidate at all.
			h3 := newProviderTestHub(now, newSeededRnd(7))
			h3.RecordOpenDesignBlock("laptop/open-design", now)
			le3 := h3.cached["laptop"]
			le3.providers[1].Usable = false
			le3.providers[1].WeeklyFull = true
			h3.cached["laptop"] = le3
			for _, id := range []string{"hub-b", "node-c"} {
				e := h3.cached[id]
				e.s.EgressFailed = true
				h3.cached[id] = e
			}
			h3.status = func(context.Context) (health.Status, bool) {
				return health.Status{MonthlyPct: 0.85, ResetAt: now.Add(30 * 24 * time.Hour), Headroom: 0.01, At: now}, true
			}
			if p, ok := h3.selectNodeFor(context.Background(), "", "sess-none-od", "conv-none-od", edge.ModelStrategyOpenDesign); ok {
				t.Fatalf("all-unusable opendesign placement = %+v; want a refusal", p)
			}
		})
	}
}

// Within the preferred family, OpenDesign priority uses the uniform OpenDesign
// draw (ignoring pace) while OpenCode priority uses the pace-weighted draw;
// time of day and the configured shares never change either.
func TestExplicitStrategyFamilyDraws(t *testing.T) {
	for _, tc := range explicitStrategyNows() {
		t.Run(tc.name, func(t *testing.T) {
			now := tc.now
			status := func(monthly float64, days int) health.Status {
				return health.Status{MonthlyPct: monthly, ResetAt: now.Add(time.Duration(days) * 24 * time.Hour), Headroom: 0.8, At: now}
			}
			usable := []hubAccount{
				{AccountID: "laptop/open-design", Provider: "open-design", provider: true, Usable: true, IsOpenDesign: true, Status: status(0.05, 20)},
				{AccountID: "node-c/open-design", Provider: "open-design", provider: true, Usable: true, IsOpenDesign: true, Status: status(0.80, 2)},
				{AccountID: "laptop/opencode-go", Provider: "opencode-go", provider: true, Usable: true, Status: status(0.10, 2)},
				{AccountID: "node-c/opencode-go", Provider: "opencode-go", provider: true, Usable: true, Status: status(0.60, 2)},
				{AccountID: "laptop/minimax", Provider: "minimax", provider: true, Usable: true, Status: status(0.80, 2)},
				{AccountID: "hub-b", Usable: true, Status: status(0.80, 2)},
			}
			h := &Hub{targetPct: 0.90, Now: func() time.Time { return now }, Rnd: func() float64 { return 0 }}

			// OpenCode priority with Rnd=0 picks the heavier-pace OpenCode Go
			// account, not the OpenDesign or MiniMax account.
			pick, branch, ok := h.explicitStrategyPlacement(usable, edge.ModelStrategyOpencode, now)
			if !ok || pick.account.AccountID != "laptop/opencode-go" || branch != placementBranchOpencode {
				t.Fatalf("opencode draw = %+v branch=%q ok=%v; want the heavier laptop/opencode-go", pick, branch, ok)
			}
			// Changing its pace changes the picked account while time does not.
			usable[2].Status = status(0.85, 2)
			usable[3].Status = status(0.20, 2)
			pick, _, _ = h.explicitStrategyPlacement(usable, edge.ModelStrategyOpencode, now)
			if pick.account.AccountID != "node-c/opencode-go" {
				t.Fatalf("opencode draw after pace change = %q; want node-c/opencode-go", pick.account.AccountID)
			}

			// OpenDesign priority draws uniformly among usable OpenDesign
			// accounts: two draws hit both of them regardless of their very
			// different paces and never pick another family.
			draws := []float64{0, 0.999}
			idx := 0
			h.Rnd = func() float64 {
				v := draws[idx%len(draws)]
				idx++
				return v
			}
			first, _, ok := h.explicitStrategyPlacement(usable, edge.ModelStrategyOpenDesign, now)
			if !ok || !first.account.IsOpenDesign || first.account.AccountID != "laptop/open-design" {
				t.Fatalf("first OpenDesign draw = %+v ok=%v", first, ok)
			}
			second, branch, ok := h.explicitStrategyPlacement(usable, edge.ModelStrategyOpenDesign, now)
			if !ok || !second.account.IsOpenDesign || second.account.AccountID != "node-c/open-design" {
				t.Fatalf("second OpenDesign draw = %+v branch=%q ok=%v", second, branch, ok)
			}

			// The default strategy takes no explicit pick at all.
			if _, _, ok := h.explicitStrategyPlacement(usable, edge.ModelStrategyDefault, now); ok {
				t.Fatal("default strategy produced an explicit family pick")
			}
			if _, _, ok := h.explicitStrategyPlacement(nil, edge.ModelStrategyOpenDesign, now); ok {
				t.Fatal("empty pool produced a pick")
			}
		})
	}
}

// The hub's own local fallback after a peer fails applies the request's
// strategy, names it in the fallback summary and log, and keeps the readable
// 503 when no own account is usable.
func TestHubFallbackAppliesExplicitStrategy(t *testing.T) {
	conv := "conv-fallback-strategy"
	messages := `[{"role":"user","content":"hi"}]`
	for _, tc := range explicitStrategyNows() {
		t.Run(tc.name, func(t *testing.T) {
			for _, c := range []struct {
				name     string
				model    string
				wantProv string
			}{
				{"opendesign", edge.ModelOpenDesign, "open-design"},
				{"opencode", edge.ModelOpencode, "opencode-go"},
			} {
				h, od, oc, _ := fallbackProviderEdge(t)
				h.Now = func() time.Time { return tc.now }
				h.Rnd = func() float64 { return 0 }
				h.mu.Lock()
				h.links["peer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
					return nil, fmt.Errorf("peer link closed")
				})}
				h.mu.Unlock()

				session := "sess-fallback-" + c.name
				body := []byte(`{"model":"` + c.model + `","messages":` + messages + `}`)
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
				req.Header.Set("X-Opencode-Session", session)
				req.Header.Set(edge.HeaderWantPlacement, "1")
				rec := httptest.NewRecorder()
				h.serveTarget(rec, req, session, conv, body, "peer", false, true, statusEntry{}, false, "", -1, nil, false)
				if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"`+c.wantProv+`"}` {
					t.Fatalf("%s fallback = %d %q; want %q", c.name, rec.Code, rec.Body.String(), c.wantProv)
				}
				wantFake := od
				otherFake := oc
				if c.wantProv == "opencode-go" {
					wantFake, otherFake = oc, od
				}
				if wantFake.count() != 1 || otherFake.count() != 0 {
					t.Fatalf("%s fallback upstreams = %d/%d; want 1/0", c.name, wantFake.count(), otherFake.count())
				}
				summary, ok := decodePlacement(rec.Header().Get(edge.HeaderPlacement))
				if !ok {
					t.Fatalf("%s missing fallback placement summary: %v", c.name, rec.Header())
				}
				rule := placementRuleOpenDesignPriority
				if c.wantProv == "opencode-go" {
					rule = placementRuleOpencodePriority
				}
				if !strings.Contains(summary.Reason, "rule="+rule) {
					t.Fatalf("%s fallback summary reason = %q; want rule=%s", c.name, summary.Reason, rule)
				}
			}

			// No usable own account keeps the existing readable 503.
			h, od, oc, _ := fallbackProviderEdge(t)
			h.Now = func() time.Time { return tc.now }
			h.RecordOpenDesignBlock("hub-a/open-design", tc.now)
			h.edge.SetProviderUsage("opencode-go", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: tc.now}, nil)
			h.mu.Lock()
			h.links["peer"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, fmt.Errorf("peer link closed")
			})}
			h.mu.Unlock()
			beforeOD, beforeOC := od.count(), oc.count()
			session := "sess-fallback-none"
			body := []byte(`{"model":"` + edge.ModelOpencode + `","messages":` + messages + `}`)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
			req.Header.Set("X-Opencode-Session", session)
			rec := httptest.NewRecorder()
			h.serveTarget(rec, req, session, conv, body, "peer", false, true, statusEntry{}, false, "", -1, nil, false)
			if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "no usable account on this hub for fallback") {
				t.Fatalf("all-unusable fallback = %d %q", rec.Code, rec.Body.String())
			}
			if od.count() != beforeOD || oc.count() != beforeOC {
				t.Fatal("all-unusable fallback dialed an upstream")
			}
		})
	}
}

func newStrategyHubNoModel(t *testing.T) (*Hub, *recUpstream, *recUpstream, *int32) {
	t.Helper()
	od := newRecUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	dir := t.TempDir()
	odKey := writeProviderKey(t, dir, "od.key", "sk-nm-od-key")
	ocKey := writeProviderKey(t, dir, "oc.key", "sk-nm-oc-key")
	e := testProviderEdge(t, "hub-a", []config.Provider{
		{
			Name: "open-design", BaseURL: od.srv.URL, SessionHeader: "X-Opencode-Session",
			RequestEncoding: "none", AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: odKey,
		},
		{
			Name: "opencode-go", BaseURL: oc.srv.URL, PathPrefix: "/inference/go/openai",
			SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: ocKey,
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

func inboundRequest(t *testing.T, body []byte, session, hint string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
	req.Header.Set("X-Opencode-Session", session)
	if hint != "" {
		req.Header.Set(edge.HeaderServedBy, hint)
	}
	req.Header.Set(edge.HeaderWantPlacement, "1")
	return req
}

// A request that must re-place an existing session uses its own model strategy,
// not the default time share, and every upstream request carries the base model
// with no internal strategy header.
func TestRouteReplacementUsesRequestStrategy(t *testing.T) {
	logs := captureLog(t)
	h, od, oc, _ := newStrategyHubNoModel(t)
	sess := &tunnel.Session{}
	h.bySession = map[*tunnel.Session]string{sess: "entry"}
	h.kinds = map[*tunnel.Session]string{sess: config.KindNode}

	// The hinted account is unknown, so the hub cannot keep it and re-places.
	session := "sess-route-strategy"
	body := []byte(`{"model":"` + edge.ModelOpencode + `","messages":[{"role":"user","content":"hi"}]}`)
	rec := httptest.NewRecorder()
	h.route(rec, inboundRequest(t, body, session, "peer/opencode-go"), sess)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("re-placement = %d %q; want opencode-go", rec.Code, rec.Body.String())
	}
	if oc.count() != 1 || od.count() != 0 {
		t.Fatalf("re-placement upstreams = %d/%d; want 1/0", oc.count(), od.count())
	}
	outbound := oc.requests()[0]
	var obj map[string]any
	if err := json.Unmarshal(outbound.body, &obj); err != nil {
		t.Fatalf("outbound body: %v", err)
	}
	if obj["model"] != edge.ModelDefault {
		t.Fatalf("outbound model = %v; want %s", obj["model"], edge.ModelDefault)
	}
	if strings.Contains(string(outbound.body), "-opencode") || strings.Contains(string(outbound.body), "-opendesign") {
		t.Fatalf("strategy suffix reached upstream: %s", outbound.body)
	}
	for k := range outbound.header {
		if strings.HasPrefix(http.CanonicalHeaderKey(k), "X-Fluffle-") {
			t.Fatalf("upstream request carried internal header %q", k)
		}
	}

	ps := h.PlacementStatus()
	if ps == nil || ps.Rule != placementRuleOpencodePriority || ps.Branch != placementBranchOpencode {
		t.Fatalf("placement status = %+v", ps)
	}
	for _, want := range []string{"rule=opencode-priority", "branch=opencode-go", "move peer/opencode-go -> hub-a/opencode-go"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("logs missing %q: %s", want, logs.String())
		}
	}
	h.mu.Lock()
	aff := h.affinity[session]
	h.mu.Unlock()
	if aff != "hub-a/opencode-go" {
		t.Fatalf("affinity = %q; want hub-a/opencode-go", aff)
	}
}

// A moved request whose prefix is summarized keeps its top-level model, so its
// re-placement still follows the strategy and its outbound body is normalized.
func TestMovedRequestKeepsStrategyModelAndNormalizesOutbound(t *testing.T) {
	h, _, oc, compCalls := newStrategyHubNoModel(t)
	sess := &tunnel.Session{}
	h.bySession = map[*tunnel.Session]string{sess: "entry"}
	h.kinds = map[*tunnel.Session]string{sess: config.KindNode}
	messages := `[{"role":"system","content":"sys"},{"role":"user","content":"one"},{"role":"assistant","content":"two"},{"role":"user","content":"three"},{"role":"assistant","content":"four"},{"role":"user","content":"five"}]`
	session := "sess-moved-strategy"
	body := []byte(`{"model":"` + edge.ModelOpencode + `","messages":` + messages + `}`)
	rec := httptest.NewRecorder()
	h.route(rec, inboundRequest(t, body, session, "peer/opencode-go"), sess)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("moved request = %d %q", rec.Code, rec.Body.String())
	}
	if *compCalls == 0 {
		t.Fatal("moved request was not summarized")
	}
	outbound := oc.requests()[0]
	var obj map[string]any
	if err := json.Unmarshal(outbound.body, &obj); err != nil {
		t.Fatalf("outbound body: %v", err)
	}
	if obj["model"] != edge.ModelDefault {
		t.Fatalf("summarized outbound model = %v; want %s", obj["model"], edge.ModelDefault)
	}
	summary, ok := decodePlacement(rec.Header().Get(edge.HeaderPlacement))
	if !ok || !strings.Contains(summary.Reason, "rule=opencode-priority") {
		t.Fatalf("moved summary = %+v ok=%v; want the opencode strategy", summary, ok)
	}
}

// A warm sticky hub session stays on its account even when a later turn names a
// different strategy: the model switch alone is neither a move nor a summary.
func TestWarmHubSessionIgnoresModelStrategy(t *testing.T) {
	logs := captureLog(t)
	h, _, _, _ := fallbackProviderEdge(t)
	h.Rnd = func() float64 { return 0 }
	const session = "sess-warm-strategy"
	h.mu.Lock()
	h.affinity[session] = "hub-a/open-design"
	h.mu.Unlock()

	p, ok := h.targetPlacementForStrategy(context.Background(), session, session, "conv-warm", "", edge.ModelStrategyOpencode)
	if !ok || !p.Kept || p.Account != "hub-a/open-design" || p.Provider != "open-design" || p.Strategy != edge.ModelStrategyDefault {
		t.Fatalf("warm placement = %+v ok=%v; want the kept OpenDesign account", p, ok)
	}
	if strings.Contains(logs.String(), "move hub-a/open-design ->") || strings.Contains(logs.String(), "rule=opencode-priority") {
		t.Fatalf("a model switch moved the warm session: %s", logs.String())
	}
}
