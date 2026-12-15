package edge

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
)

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

// MiniMax's Token Plan usage limit is HTTP 402, not 429. The request must cool
// MiniMax once and transparently retry on the next usable provider; a later
// turn sticks to that provider while MiniMax is cooling.
func TestMiniMaxQuota402FallsBackToNextProvider(t *testing.T) {
	logs := captureLogs(t)
	mm := newFakeUpstream(t, http.StatusPaymentRequired, `{"type":"error","error":{"type":"insufficient_balance_error","message":"当前已达到 Token Plan 用量上限 (2067)","http_code":"402"}}`)
	od := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMiniMaxHubEdge(t, mm.srv.URL, od.srv.URL, oc.srv.URL)
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	first := serveChat(e, chatRequest("sess-mm-402", body))
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("402 fallback = %d %q", first.Code, first.Body.String())
	}
	if mm.count() != 1 || od.count() != 1 || oc.count() != 0 {
		t.Fatalf("402 fallback requests mm=%d od=%d oc=%d; want 1/1/0", mm.count(), od.count(), oc.count())
	}
	if got := string(od.requests()[0].body); got != string(rewrittenModel(t, body, "deepseek-v4.1-flash-eco")) {
		t.Fatalf("fallback body = %q", got)
	}
	ps := e.ProviderStatuses()
	for _, p := range ps {
		if p.Name == "minimax" {
			if p.Usable || !p.Cooling || p.Reason != reasonRateLimited {
				t.Fatalf("minimax status after 402 = %+v", p)
			}
		}
	}

	second := serveChat(e, chatRequest("sess-mm-402", body))
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("sticky turn = %d %q", second.Code, second.Body.String())
	}
	if mm.count() != 1 || od.count() != 2 {
		t.Fatalf("sticky requests mm=%d od=%d; want 1/2", mm.count(), od.count())
	}
	text := logs.String()
	if !strings.Contains(text, "reason=quota_exhausted") || !strings.Contains(text, "selected=minimax") || !strings.Contains(text, "selected=open-design") {
		t.Fatalf("logs missing 402 fallback details: %s", text)
	}
}

// A last usable provider's 402 is still passed through with its body and
// records the cooldown; it is not turned into a summary or 503.
func TestMiniMaxQuota402PassesThroughWhenLastProvider(t *testing.T) {
	logs := captureLogs(t)
	mm := newFakeUpstream(t, http.StatusPaymentRequired, `{"error":{"type":"insufficient_balance_error","http_code":"402"}}`)
	oc := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMiniMaxHubEdge(t, mm.srv.URL, "http://127.0.0.1:1", oc.srv.URL)
	// Remove the middle provider so MiniMax's 402 is the last usable response.
	if len(e.providers) != 3 {
		t.Fatalf("providers = %d; want 3", len(e.providers))
	}
	e.providers = []*providerRuntime{e.providers[0], e.providers[2]}
	e.provMu.Lock()
	e.providers[1].cooldownUntil = time.Now().Add(time.Hour)
	e.provMu.Unlock()

	rec := serveChat(e, chatRequest("sess-mm-402-last", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	if rec.Code != http.StatusPaymentRequired || !strings.Contains(rec.Body.String(), "insufficient_balance_error") {
		t.Fatalf("last 402 = %d %q", rec.Code, rec.Body.String())
	}
	if mm.count() != 1 {
		t.Fatalf("minimax requests = %d; want 1", mm.count())
	}
	if !strings.Contains(logs.String(), "quota_exhausted") {
		t.Fatalf("logs missing quota_exhausted: %s", logs.String())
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
