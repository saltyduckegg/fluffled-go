package edge

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
)

// Only the three exact top-level JSON model strings select a strategy; every
// other body keeps the default routing.
func TestModelStrategyClassifiesExactModelIds(t *testing.T) {
	cases := []struct {
		name string
		body string
		want ModelStrategy
	}{
		{"default", `{"model":"deepseek-v4.1-flash"}`, ModelStrategyDefault},
		{"open-design priority", `{"model":"deepseek-v4.1-flash-opendesign"}`, ModelStrategyOpenDesign},
		{"opencode priority", `{"model":"deepseek-v4.1-flash-opencode"}`, ModelStrategyOpencode},
		{"missing model", `{}`, ModelStrategyDefault},
		{"non-string model", `{"model":123}`, ModelStrategyDefault},
		{"null model", `{"model":null}`, ModelStrategyDefault},
		{"malformed json", `{"model":`, ModelStrategyDefault},
		{"non-object body", `["deepseek-v4.1-flash-opendesign"]`, ModelStrategyDefault},
		{"unknown model", `{"model":"client-model"}`, ModelStrategyDefault},
		{"other suffix", `{"model":"deepseek-v4.1-flash-other"}`, ModelStrategyDefault},
		{"case differs", `{"model":"deepseek-v4.1-flash-OPENDESIGN"}`, ModelStrategyDefault},
		{"empty model", `{"model":""}`, ModelStrategyDefault},
		{"empty body", ``, ModelStrategyDefault},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ModelStrategyFromBody([]byte(tc.body)); got != tc.want {
				t.Fatalf("ModelStrategyFromBody(%s) = %q; want %q", tc.body, got, tc.want)
			}
		})
	}

	// NormalizedModel maps the two suffix ids to the base and leaves every
	// other model unchanged.
	if got := NormalizedModel(ModelOpenDesign); got != ModelDefault {
		t.Fatalf("NormalizedModel(open-design) = %q", got)
	}
	if got := NormalizedModel(ModelOpencode); got != ModelDefault {
		t.Fatalf("NormalizedModel(opencode) = %q", got)
	}
	for _, model := range []string{ModelDefault, "client-model", ""} {
		if got := NormalizedModel(model); got != model {
			t.Fatalf("NormalizedModel(%q) = %q; want unchanged", model, got)
		}
	}
}

func newProviderOrderEdge(t *testing.T, order []string, upstream map[string]string) *Edge {
	t.Helper()
	dir := t.TempDir()
	providers := make([]config.Provider, 0, len(order))
	for _, name := range order {
		providers = append(providers, config.Provider{
			Name:            name,
			BaseURL:         upstream[name],
			SessionHeader:   "X-Session-Id",
			RequestEncoding: "none",
			AuthHeader:      "Authorization",
			AuthScheme:      "Bearer",
			KeyFile:         writeTestKey(t, dir, name+".key", "sk-"+name+"-dummy"),
			CooldownSeconds: 60,
		})
	}
	cfg := &config.Config{ID: "node-1", KeyID: "node-1", SessionSalt: testSalt, Providers: providers}
	e, err := New(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// A cold/new local selection applies the explicit strategy before the
// configured priority order in both provider orders; the default keeps the
// configured order, and outbound bodies carry the base model.
func TestEdgeLocalSelectionAppliesExplicitStrategies(t *testing.T) {
	orders := [][]string{{"open-design", "opencode-go"}, {"opencode-go", "open-design"}}
	for _, order := range orders {
		name := strings.Join(order, ">")
		t.Run(name, func(t *testing.T) {
			odUp := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
			ocUp := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newProviderOrderEdge(t, order, map[string]string{
				"open-design": odUp.srv.URL, "opencode-go": ocUp.srv.URL,
			})
			e.SetNow(fixedNow(time.Date(2026, 12, 15, 2, 0, 0, 0, time.UTC)))

			check := func(label, model, wantProvider string, wantFake, otherFake *fakeUpstream) {
				t.Helper()
				wantBefore, otherBefore := wantFake.count(), otherFake.count()
				rec := serveChat(e, chatRequest("sess-"+label, `{"model":"`+model+`","stream":true,"messages":[]}`))
				if rec.Code != http.StatusOK {
					t.Fatalf("%s status = %d body %q", label, rec.Code, rec.Body.String())
				}
				if got := rec.Body.String(); got != `{"provider":"`+wantProvider+`"}` {
					t.Fatalf("%s served by %q; want %q", label, got, wantProvider)
				}
				if wantFake.count() != wantBefore+1 || otherFake.count() != otherBefore {
					t.Fatalf("%s upstream counts = %d/%d; want one new request only", label, wantFake.count(), otherFake.count())
				}
				req := wantFake.requests()[wantFake.count()-1]
				var obj map[string]any
				if err := json.Unmarshal(req.body, &obj); err != nil {
					t.Fatalf("%s body: %v", label, err)
				}
				if obj["model"] != ModelDefault {
					t.Fatalf("%s outbound model = %v; want %s", label, obj["model"], ModelDefault)
				}
				if strings.Contains(string(req.body), "-opendesign") || strings.Contains(string(req.body), "-opencode") {
					t.Fatalf("%s strategy suffix reached upstream: %s", label, req.body)
				}
			}

			// Default keeps the first configured provider.
			check("default", ModelDefault, order[0], fakeForName(order[0], odUp, ocUp), fakeForName(order[1], odUp, ocUp))
			// Explicit strategies ignore the configured order.
			check("opendesign", ModelOpenDesign, "open-design", odUp, ocUp)
			check("opencode", ModelOpencode, "opencode-go", ocUp, odUp)
		})
	}
}

func fakeForName(name string, od, oc *fakeUpstream) *fakeUpstream {
	if name == "open-design" {
		return od
	}
	return oc
}

// A preferred family that is unusable falls back to the other usable provider
// in the configured order, and a fully unusable set keeps the readable 503
// without dialing an upstream.
func TestEdgeLocalExplicitStrategyFallbackAndReadable503(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	odUp := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	ocUp := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	ups := map[string]string{"open-design": odUp.srv.URL, "opencode-go": ocUp.srv.URL}

	e := newProviderOrderEdge(t, []string{"open-design", "opencode-go"}, ups)
	e.SetNow(fixedNow(now))
	e.SetProviderUsage("opencode-go", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	rec := serveChat(e, chatRequest("sess-oc-cooling", `{"model":"`+ModelOpencode+`","messages":[]}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("opencode fallback = %d %q; want open-design", rec.Code, rec.Body.String())
	}
	if got := odUp.count(); got != 1 {
		t.Fatalf("fallback upstream requests = %d; want 1", got)
	}

	// Opendesign priority with the OpenDesign provider weekly full also falls
	// back to OpenCode Go (the edge skips a weekly-full provider).
	e2 := newProviderOrderEdge(t, []string{"open-design", "opencode-go"}, ups)
	e2.SetNow(fixedNow(now))
	e2.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	rec = serveChat(e2, chatRequest("sess-od-full", `{"model":"`+ModelOpenDesign+`","messages":[]}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("opendesign fallback = %d %q; want opencode-go", rec.Code, rec.Body.String())
	}

	// No usable provider keeps the readable 503 naming every provider and
	// reason, and no upstream is dialed.
	odBefore, ocBefore := odUp.count(), ocUp.count()
	e3 := newProviderOrderEdge(t, []string{"open-design", "opencode-go"}, ups)
	e3.SetNow(fixedNow(now))
	e3.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	e3.SetProviderUsage("opencode-go", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	for _, model := range []string{ModelDefault, ModelOpenDesign, ModelOpencode} {
		rec = serveChat(e3, chatRequest("sess-none-"+model, `{"model":"`+model+`","messages":[]}`))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s all unavailable status = %d; want 503", model, rec.Code)
		}
		for _, want := range []string{"open-design", "opencode-go", "weekly quota full"} {
			if !strings.Contains(rec.Body.String(), want) {
				t.Fatalf("%s 503 body = %q; want %q", model, rec.Body.String(), want)
			}
		}
	}
	if odUp.count() != odBefore || ocUp.count() != ocBefore {
		t.Fatal("an all-unavailable request dialed an upstream")
	}
}

// A warm sticky session stays on its provider even when a later turn names a
// different strategy, including after the strategy's preferred provider has
// recovered.
func TestEdgeWarmStickySessionIgnoresModelStrategy(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	odUp := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	ocUp := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newProviderOrderEdge(t, []string{"open-design", "opencode-go"}, map[string]string{
		"open-design": odUp.srv.URL, "opencode-go": ocUp.srv.URL,
	})
	e.SetNow(fixedNow(now))
	// OpenDesign is weekly full at the cold point, so the default order picks
	// OpenCode Go and the session sticks to it.
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	rec := serveChat(e, chatRequest("sess-sticky", `{"model":"`+ModelDefault+`","messages":[]}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("cold request = %d %q; want opencode-go", rec.Code, rec.Body.String())
	}
	// The preferred provider recovers, but the warm turn naming the OpenDesign
	// strategy stay on the sticky account: a manual model switch is not a move.
	e.SetProviderUsage("open-design", meter.Snapshot{FetchedAt: now}, nil)
	rec = serveChat(e, chatRequest("sess-sticky", `{"model":"`+ModelOpenDesign+`","messages":[]}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("warm strategy turn = %d %q; want sticky opencode-go", rec.Code, rec.Body.String())
	}
	if got := odUp.count(); got != 0 {
		t.Fatalf("OpenDesign received %d warm requests; want 0", got)
	}
	if got := ocUp.count(); got != 2 {
		t.Fatalf("OpenCode Go received %d requests; want 2", got)
	}
}

// Outbound model normalization applies to every provider without its own
// model, for every strategy id and on the fallback attempt, while a provider
// override wins verbatim and unknown/non-JSON bodies pass through.
func TestOutboundModelNormalizationAcrossProviders(t *testing.T) {
	odUp := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	ocUp := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, odUp.srv.URL, ocUp.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) { p1.Model = ""; p2.Model = "" },
	})
	e.SetNow(fixedNow(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)))

	for _, tc := range []struct {
		model string
		fake  *fakeUpstream
	}{
		{ModelOpenDesign, odUp},
		{ModelOpencode, ocUp},
		{ModelDefault, odUp},
	} {
		before := tc.fake.count()
		rec := serveChat(e, chatRequest("sess-norm-"+tc.model, `{"model":"`+tc.model+`","stream":true,"max_tokens":8,"messages":[]}`))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d", tc.model, rec.Code)
		}
		if tc.fake.count() != before+1 {
			t.Fatalf("%s upstream requests = %d; want one new", tc.model, tc.fake.count()-before)
		}
		reqs := tc.fake.requests()
		last := reqs[len(reqs)-1]
		var obj map[string]any
		if err := json.Unmarshal(last.body, &obj); err != nil {
			t.Fatalf("%s body: %v", tc.model, err)
		}
		if obj["model"] != ModelDefault {
			t.Fatalf("%s outbound model = %v; want %s", tc.model, obj["model"], ModelDefault)
		}
		if obj["stream"] != true || obj["max_tokens"] != float64(8) {
			t.Fatalf("%s other JSON fields lost: %v", tc.model, obj)
		}
	}
	// An unknown client model passes through untouched.
	rec := serveChat(e, chatRequest("sess-unknown", `{"model":"client-model","notes":"keep"}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("unknown model status = %d", rec.Code)
	}
	reqs := odUp.requests()
	if got := string(reqs[len(reqs)-1].body); got != `{"model":"client-model","notes":"keep"}` {
		t.Fatalf("unknown model body = %q; want unchanged", got)
	}

	// A provider model override wins verbatim for any strategy id.
	e2 := newMultiProviderEdge(t, odUp.srv.URL, ocUp.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) { p1.Model = "custom-model"; p2.Model = "custom-model" },
	})
	for _, tc := range []struct {
		model string
		fake  *fakeUpstream
	}{
		{ModelOpenDesign, odUp},
		{ModelOpencode, ocUp},
	} {
		before := tc.fake.count()
		rec = serveChat(e2, chatRequest("sess-override-"+tc.model, `{"model":"`+tc.model+`","messages":[]}`))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s override status = %d", tc.model, rec.Code)
		}
		if tc.fake.count() != before+1 {
			t.Fatalf("%s override requests = %d; want one new", tc.model, tc.fake.count()-before)
		}
		req := tc.fake.requests()[tc.fake.count()-1]
		var obj map[string]any
		if err := json.Unmarshal(req.body, &obj); err != nil {
			t.Fatal(err)
		}
		if obj["model"] != "custom-model" {
			t.Fatalf("%s override model = %v; want custom-model", tc.model, obj["model"])
		}
	}

	// A gzip request decodes to normalized JSON with other fields preserved.
	e3 := newMultiProviderEdge(t, odUp.srv.URL, ocUp.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) { p1.Model = ""; p1.RequestEncoding = "gzip"; p2.Model = "" },
	})
	original := `{"model":"` + ModelOpenDesign + `","stream":false,"messages":[{"role":"user","content":"gz"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(gzipTest(t, original)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-Session-Id", "sess-norm-gzip")
	rec = serveChat(e3, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("gzip status = %d body %q", rec.Code, rec.Body.String())
	}
	reqs = odUp.requests()
	last := reqs[len(reqs)-1]
	if last.header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("outbound encoding = %q; want gzip", last.header.Get("Content-Encoding"))
	}
	plain := ungzipTest(t, last.body)
	var obj map[string]any
	if err := json.Unmarshal([]byte(plain), &obj); err != nil {
		t.Fatal(err)
	}
	if obj["model"] != ModelDefault || obj["stream"] != false {
		t.Fatalf("gzip outbound body = %s", plain)
	}

	// A non-JSON body passes through unchanged even without a provider model.
	textReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("not json at all"))
	textReq.Header.Set("Content-Type", "text/plain")
	textReq.Header.Set("X-Session-Id", "sess-norm-text")
	rec = serveChat(e, textReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("non-JSON status = %d", rec.Code)
	}
	reqs = odUp.requests()
	if got := string(reqs[len(reqs)-1].body); got != "not json at all" {
		t.Fatalf("non-JSON body = %q; want unchanged", got)
	}

	// Every attempt normalizes: a strategy request whose first provider is
	// rate limited sends the base model from the fallback provider too.
	e4 := newMultiProviderEdge(t, odUp.srv.URL, ocUp.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) { p1.Model = ""; p2.Model = "" },
	})
	odUp.set(http.StatusTooManyRequests, `{"error":{"type":"rate_limit_error"}}`)
	rec = serveChat(e4, chatRequest("sess-norm-retry", `{"model":"`+ModelOpencode+`","messages":[]}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("retry response = %d %q", rec.Code, rec.Body.String())
	}
	ocReqs := ocUp.requests()
	var retryObj map[string]any
	if err := json.Unmarshal(ocReqs[len(ocReqs)-1].body, &retryObj); err != nil {
		t.Fatal(err)
	}
	if retryObj["model"] != ModelDefault {
		t.Fatalf("fallback attempt model = %v; want %s", retryObj["model"], ModelDefault)
	}
}

// A client cannot steer the strategy with a forged internal header: the body's
// model decides, and no strategy marker reaches the upstream or the client.
func TestEdgeStrategyCannotBeForgedAndHeadersStayClean(t *testing.T) {
	odUp := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	ocUp := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, odUp.srv.URL, ocUp.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) { p1.Model = ""; p2.Model = "" },
	})
	req := chatRequest("sess-forged", `{"model":"`+ModelOpencode+`","messages":[]}`)
	req.Header.Set(HeaderProviderHint, "open-design")
	req.Header.Set("X-Fluffle-Strategy", "opencode-priority")
	req.Header.Set("X-Fluffle-Want-Placement", "1")
	rec := serveChat(e, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("forged header request = %d %q; want the body strategy (opencode-go)", rec.Code, rec.Body.String())
	}
	for k := range rec.Header() {
		if strings.HasPrefix(http.CanonicalHeaderKey(k), "X-Fluffle-") {
			t.Fatalf("client response carried internal header %q", k)
		}
	}
	reqs := ocUp.requests()
	last := reqs[len(reqs)-1]
	for k := range last.header {
		if strings.HasPrefix(http.CanonicalHeaderKey(k), "X-Fluffle-") {
			t.Fatalf("upstream request carried internal header %q", k)
		}
	}
	var obj map[string]any
	if err := json.Unmarshal(last.body, &obj); err != nil {
		t.Fatal(err)
	}
	if obj["model"] != ModelDefault {
		t.Fatalf("outbound model = %v; want %s", obj["model"], ModelDefault)
	}
}
