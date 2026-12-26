package edge

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
)

type providerHintRecorder struct {
	provider string
}

func (r *providerHintRecorder) Target(string, string, int, bool) (string, bool, bool) {
	return "", false, false
}

func (r *providerHintRecorder) Failover(context.Context, string, string, bool) string {
	return ""
}

func (r *providerHintRecorder) Forward(http.ResponseWriter, *http.Request, []byte, string) bool {
	return false
}

func (r *providerHintRecorder) LocalProviderHint(string, string, bool) string {
	return r.provider
}

func (r *providerHintRecorder) RecordLocalProvider(_, _ string, _ bool, provider string) {
	r.provider = provider
}

const (
	// MiniMax's default traffic chain on a hub: MiniMax -> OpenDesign ->
	// OpenCode Go.
	testMiniMaxKey  = "sk-minimax-dummy-3333"
	testMiniMaxHost = "https://api.minimaxi.com"
)

func newMiniMaxHubEdge(t *testing.T, minimaxURL, odURL, goURL string) *Edge {
	t.Helper()
	dir := t.TempDir()
	mmPath := writeTestKey(t, dir, "minimax.txt", testMiniMaxKey)
	odPath := writeTestKey(t, dir, "open-design.key", testKeyOne)
	goPath := writeTestKey(t, dir, "opencode-go.key", testKeyTwo)
	providers := []config.Provider{
		{
			Name: "minimax", BaseURL: minimaxURL, PathPrefix: "",
			SessionHeader: "X-Session-Id", RequestEncoding: "auto",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: mmPath, Model: "DeepSeek-Flash", CooldownSeconds: 60,
		},
		{
			Name: "open-design", BaseURL: odURL, PathPrefix: "",
			SessionHeader: "X-Session-Id", RequestEncoding: "none",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: odPath, Model: "deepseek-v4.1-flash-eco", CooldownSeconds: 60,
		},
		{
			Name: edgeOpencode, BaseURL: goURL, PathPrefix: "/inference/go/openai",
			SessionHeader: "X-Session-Id", RequestEncoding: "none",
			UsageURL: "/usage", UsageKey: "opencode",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: goPath, CooldownSeconds: 60,
		},
	}
	e, err := New(&config.Config{
		ID: "hub-a", KeyID: "hub-a", SessionSalt: testSalt, Providers: providers,
	}, "")
	if err != nil {
		t.Fatalf("edge.New: %v", err)
	}
	return e
}

const edgeOpencode = "opencode-go"

// AC2: the MiniMax request carries its own shape: model DeepSeek-Flash, its
// own key, no gzip, the configured session header, and no other provider's key
// or extra header.
func TestMiniMaxRequestShapeIsIsolated(t *testing.T) {
	mm := newFakeUpstream(t, http.StatusOK, `{"provider":"minimax"}`)
	od := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMiniMaxHubEdge(t, mm.srv.URL, od.srv.URL, oc.srv.URL)

	rec := serveChat(e, chatRequest("sess-mm", `{"model":"client-model","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"minimax"}` {
		t.Fatalf("response = %d %q", rec.Code, rec.Body.String())
	}
	if od.count() != 0 || oc.count() != 0 {
		t.Fatalf("other providers contacted: open-design=%d opencode-go=%d", od.count(), oc.count())
	}
	reqs := mm.requests()
	if len(reqs) != 1 {
		t.Fatalf("minimax requests = %d; want 1", len(reqs))
	}
	r := reqs[0]
	if r.path != "/v1/chat/completions" {
		t.Fatalf("minimax path = %q; want /v1/chat/completions", r.path)
	}
	if got := r.header.Get("Authorization"); got != "Bearer "+testMiniMaxKey {
		t.Fatalf("minimax authorization = %q", got)
	}
	if got := r.header.Get("Content-Encoding"); got != "" {
		t.Fatalf("minimax request was compressed: %q", got)
	}
	if got := r.header.Get("X-Session-Id"); got != "sess-mm" {
		t.Fatalf("minimax session header = %q", got)
	}
	var body map[string]any
	if err := json.Unmarshal(r.body, &body); err != nil {
		t.Fatal(err)
	}
	if body["model"] != "DeepSeek-Flash" {
		t.Fatalf("minimax model = %v; want DeepSeek-Flash", body["model"])
	}
	if body["stream"] != true {
		t.Fatalf("minimax body lost the client's fields: %s", r.body)
	}
	for _, other := range []string{testKeyOne, testKeyTwo} {
		if strings.Contains(string(r.body), other) || strings.Contains(r.header.Get("Authorization"), other) {
			t.Fatalf("another provider's key reached MiniMax: %s", r.body)
		}
	}
	if got := r.header.Get("X-Provider"); got != "" {
		t.Fatalf("an extra header leaked to MiniMax: %q", got)
	}
}

// AC3: MiniMax is first; while it is usable OpenDesign is not contacted. After
// a MiniMax 429 the same buffered request is served by OpenDesign with the
// unchanged body, the session sticks to OpenDesign, and logs name the provider
// and the skip reason without a key.
func TestMiniMaxPriorityAndRateLimitFallback(t *testing.T) {
	logs := captureLogs(t)
	mm := newFakeUpstream(t, http.StatusOK, `{"provider":"minimax"}`)
	od := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMiniMaxHubEdge(t, mm.srv.URL, od.srv.URL, oc.srv.URL)
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	first := serveChat(e, chatRequest("sess-mm-429", body))
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"minimax"}` {
		t.Fatalf("first turn = %d %q", first.Code, first.Body.String())
	}
	if od.count() != 0 || oc.count() != 0 {
		t.Fatalf("first turn contacted other providers: od=%d oc=%d", od.count(), oc.count())
	}

	mm.set(http.StatusTooManyRequests, `{"error":{"message":"plan spent"}}`)
	second := serveChat(e, chatRequest("sess-mm-429", body))
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("429 fallback = %d %q", second.Code, second.Body.String())
	}
	if mm.count() != 2 || od.count() != 1 || oc.count() != 0 {
		t.Fatalf("fallback requests mm=%d od=%d oc=%d; want 2/1/0", mm.count(), od.count(), oc.count())
	}
	odReqs := od.requests()
	if len(odReqs) != 1 || string(odReqs[0].body) != string(rewrittenModel(t, body, "deepseek-v4.1-flash-eco")) {
		t.Fatalf("open-design body = %v; want the unchanged client body with its own model", odReqs)
	}

	// A later turn sticks to the fallback provider while it is usable.
	third := serveChat(e, chatRequest("sess-mm-429", body))
	if third.Code != http.StatusOK || third.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("sticky turn = %d %q", third.Code, third.Body.String())
	}
	if od.count() != 2 || mm.count() != 2 || oc.count() != 0 {
		t.Fatalf("sticky requests mm=%d od=%d oc=%d; want 2/2/0", mm.count(), od.count(), oc.count())
	}

	text := logs.String()
	for _, want := range []string{"selected=minimax", "selected=open-design", "rate_limited"} {
		if !strings.Contains(text, want) {
			t.Fatalf("logs missing %q: %s", want, text)
		}
	}
	for _, secret := range []string{testMiniMaxKey, testKeyOne, testKeyTwo} {
		if strings.Contains(text, secret) {
			t.Fatalf("logs leaked %q", secret)
		}
	}
}

// A provider hint must follow the provider that actually served the request.
// Otherwise a local fallback succeeds once but the next turn is pinned back to
// the provider that just returned the quota error.
func TestMiniMaxFallbackUpdatesLocalProviderHint(t *testing.T) {
	mm := newFakeUpstream(t, http.StatusOK, `{"provider":"minimax"}`)
	od := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMiniMaxHubEdge(t, mm.srv.URL, od.srv.URL, oc.srv.URL)
	fwd := &providerHintRecorder{}
	e.SetForwarder(fwd)
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	if rec := serveChat(e, chatRequest("sess-mm-hint", body)); rec.Code != http.StatusOK {
		t.Fatalf("initial response = %d %q", rec.Code, rec.Body.String())
	}
	if fwd.provider != "minimax" {
		t.Fatalf("initial provider hint = %q, want minimax", fwd.provider)
	}

	mm.set(http.StatusTooManyRequests, `{"error":{"code":2067,"message":"Token Plan usage limit reached"}}`)
	rec := serveChat(e, chatRequest("sess-mm-hint", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("fallback response = %d %q", rec.Code, rec.Body.String())
	}
	if fwd.provider != "open-design" {
		t.Fatalf("fallback provider hint = %q, want open-design", fwd.provider)
	}

	rec = serveChat(e, chatRequest("sess-mm-hint", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("sticky fallback response = %d %q", rec.Code, rec.Body.String())
	}
	if mm.count() != 2 || od.count() != 2 || oc.count() != 0 {
		t.Fatalf("requests = minimax:%d open-design:%d opencode:%d; want 2/2/0", mm.count(), od.count(), oc.count())
	}
}

func TestWalletBalance402FallsBackToAnotherProvider(t *testing.T) {
	logs := captureLogs(t)
	mm := newFakeUpstream(t, http.StatusPaymentRequired, `{"type":"error","error":{"type":"insufficient_balance_error","message":"API wallet balance limit reached","http_code":"402"}}`)
	od := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMiniMaxHubEdge(t, mm.srv.URL, od.srv.URL, oc.srv.URL)
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	first := serveChat(e, chatRequest("sess-wallet-402", body))
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("402 fallback = %d %q", first.Code, first.Body.String())
	}
	if mm.count() != 1 || od.count() != 1 || oc.count() != 0 {
		t.Fatalf("requests = minimax:%d open-design:%d opencode:%d; want 1/1/0", mm.count(), od.count(), oc.count())
	}
	for _, p := range e.ProviderStatuses() {
		if p.Name == "minimax" && (p.Usable || !p.Cooling || p.Reason != reasonRateLimited) {
			t.Fatalf("minimax status after 402 = %+v", p)
		}
	}

	second := serveChat(e, chatRequest("sess-wallet-402", body))
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("sticky fallback = %d %q", second.Code, second.Body.String())
	}
	if mm.count() != 1 || od.count() != 2 {
		t.Fatalf("sticky requests = minimax:%d open-design:%d; want 1/2", mm.count(), od.count())
	}
	if text := logs.String(); !strings.Contains(text, "reason=quota_exhausted") {
		t.Fatalf("logs missing quota fallback: %s", text)
	}
}

func TestWalletBalance402PassesThroughWhenNoProviderRemains(t *testing.T) {
	mm := newFakeUpstream(t, http.StatusPaymentRequired, `{"error":{"type":"insufficient_balance_error","message":"API wallet balance limit reached","http_code":"402"}}`)
	od := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	e := newMiniMaxHubEdge(t, mm.srv.URL, "http://127.0.0.1:1", od.srv.URL)
	e.providers = []*providerRuntime{e.providers[0]}

	rec := serveChat(e, chatRequest("sess-wallet-402-last", `{"model":"m"}`))
	if rec.Code != http.StatusPaymentRequired || !strings.Contains(rec.Body.String(), "insufficient_balance_error") {
		t.Fatalf("last 402 = %d %q", rec.Code, rec.Body.String())
	}
	if mm.count() != 1 {
		t.Fatalf("minimax requests = %d; want 1", mm.count())
	}
	for _, p := range e.ProviderStatuses() {
		if p.Name == "minimax" && !strings.Contains(p.Error, "quota exhausted") {
			t.Fatalf("minimax status after pass-through = %+v", p)
		}
	}
}

func TestWalletBalance402PassesThroughWhenFallbackCannotConnect(t *testing.T) {
	mm := newFakeUpstream(t, http.StatusPaymentRequired, `{"error":{"type":"insufficient_balance_error","message":"API wallet balance limit reached","http_code":"402"}}`)
	od := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	e := newMiniMaxHubEdge(t, mm.srv.URL, od.srv.URL, od.srv.URL)
	e.providers = e.providers[:2]
	e.providers[1].cfg.BaseURL = "http://127.0.0.1:1"

	rec := serveChat(e, chatRequest("sess-wallet-402-connect-failure", `{"model":"m"}`))
	if rec.Code != http.StatusPaymentRequired || !strings.Contains(rec.Body.String(), "insufficient_balance_error") {
		t.Fatalf("402 after fallback connection failure = %d %q", rec.Code, rec.Body.String())
	}
	if mm.count() != 1 {
		t.Fatalf("minimax requests = %d; want 1", mm.count())
	}
}

// AC4: MiniMax appears once in status with its own state, no credential, and no
// usage snapshot of its own (empty usage_url). A usage update on another
// provider leaves it unchanged.
func TestMiniMaxStatusIsVisibleAndIsolated(t *testing.T) {
	mm := newFakeUpstream(t, http.StatusOK, `{}`)
	od := newFakeUpstream(t, http.StatusOK, `{}`)
	oc := newFakeUpstream(t, http.StatusOK, `{}`)
	e := newMiniMaxHubEdge(t, mm.srv.URL, od.srv.URL, oc.srv.URL)
	now := time.Now()

	raw, err := json.Marshal(e.StatusProviders())
	if err != nil {
		t.Fatal(err)
	}
	var list []map[string]any
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatal(err)
	}
	if len(list) != 3 {
		t.Fatalf("providers = %d; want 3", len(list))
	}
	var mini map[string]any
	for _, p := range list {
		if p["name"] == "minimax" {
			mini = p
		}
	}
	if mini == nil {
		t.Fatalf("minimax missing from status: %s", raw)
	}
	if mini["model"] != "DeepSeek-Flash" || mini["order"] != float64(1) {
		t.Fatalf("minimax status = %+v", mini)
	}
	if mini["ok"] != false || mini["fresh"] != false {
		t.Fatalf("minimax reported a usage snapshot: %+v", mini)
	}
	if mini["windows"].(map[string]any)["monthly"].(map[string]any)["percent"] != float64(0) {
		t.Fatalf("minimax borrowed another snapshot: %+v", mini["windows"])
	}
	for _, secret := range []string{testMiniMaxKey, testKeyOne, testKeyTwo} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("status leaked %q: %s", secret, raw)
		}
	}

	// A poll on OpenCode leaves MiniMax's own snapshot state untouched.
	e.SetProviderUsage(edgeOpencode, meter.Snapshot{
		Monthly: meter.Window{Percent: 10, ResetsAt: now.Add(10 * 24 * time.Hour)}, FetchedAt: now,
	}, nil)
	raw, _ = json.Marshal(e.StatusProviders())
	var after []map[string]any
	if err := json.Unmarshal(raw, &after); err != nil {
		t.Fatal(err)
	}
	for _, p := range after {
		if p["name"] == "minimax" {
			if p["ok"] != false || p["error"] != nil && p["error"] != "" {
				t.Fatalf("minimax state changed by another provider's poll: %+v", p)
			}
		}
	}

	// A missing MiniMax key file fails edge construction naming that provider.
	cfg := &config.Config{
		ID: "hub-a", KeyID: "hub-a", SessionSalt: testSalt,
		Providers: []config.Provider{{
			Name: "minimax", BaseURL: testMiniMaxHost, PathPrefix: "",
			SessionHeader: "X-Session-Id", AuthHeader: "Authorization",
			AuthScheme: "Bearer", KeyFile: "does-not-exist.txt",
		}},
	}
	if _, err := New(cfg, ""); err == nil || !strings.Contains(err.Error(), `"minimax"`) {
		t.Fatalf("missing minimax key error = %v", err)
	}
}

// rewrittenModel returns the client body with its top-level model replaced,
// matching the edge's outbound rewrite for a provider.
func rewrittenModel(t *testing.T, body, model string) []byte {
	t.Helper()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &obj); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(model)
	obj["model"] = raw
	out, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
