package edge

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/secret"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

const (
	testKeyOne = "sk-open-design-dummy-1111"
	testKeyTwo = "sk-opencode-dummy-2222"
)

type capturedReq struct {
	method string
	path   string
	header http.Header
	body   []byte
}

type fakeUpstream struct {
	srv *httptest.Server
	mu  sync.Mutex
	req []capturedReq
	// status/body state for the default handler
	code       int32
	body       string
	retryAfter string
}

func newFakeUpstream(t *testing.T, code int, body string) *fakeUpstream {
	t.Helper()
	u := &fakeUpstream{code: int32(code), body: body}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		u.mu.Lock()
		u.req = append(u.req, capturedReq{method: r.Method, path: r.URL.Path, header: r.Header.Clone(), body: b})
		code := int(atomic.LoadInt32(&u.code))
		body := u.body
		retryAfter := u.retryAfter
		u.mu.Unlock()
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(u.srv.Close)
	return u
}

func (u *fakeUpstream) set(code int, body string) {
	atomic.StoreInt32(&u.code, int32(code))
	u.mu.Lock()
	u.body = body
	u.mu.Unlock()
}

func (u *fakeUpstream) setRetryAfter(v string) {
	u.mu.Lock()
	u.retryAfter = v
	u.mu.Unlock()
}

func (u *fakeUpstream) requests() []capturedReq {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make([]capturedReq, len(u.req))
	copy(out, u.req)
	return out
}

func (u *fakeUpstream) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.req)
}

func writeTestKey(t *testing.T, dir, name, value string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(value+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

type multiEdgeOptions struct {
	keyOne     string
	keyTwo     string
	sealedTwo  bool
	passphrase string
	edit       func(p1, p2 *config.Provider)
}

func newMultiProviderEdge(t *testing.T, p1URL, p2URL string, opts multiEdgeOptions) *Edge {
	t.Helper()
	dir := t.TempDir()
	keyOne := opts.keyOne
	if keyOne == "" {
		keyOne = testKeyOne
	}
	keyTwo := opts.keyTwo
	if keyTwo == "" {
		keyTwo = testKeyTwo
	}
	key1Path := writeTestKey(t, dir, "open-design.key", keyOne)
	var key2Path string
	if opts.sealedTwo {
		blob, err := secret.Encrypt(keyTwo, opts.passphrase)
		if err != nil {
			t.Fatal(err)
		}
		key2Path = filepath.Join(dir, "opencode-go.key")
		if err := os.WriteFile(key2Path, blob, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(config.PassphraseEnv, opts.passphrase)
	} else {
		key2Path = writeTestKey(t, dir, "opencode-go.key", keyTwo)
	}
	p1 := config.Provider{
		Name:            "open-design",
		BaseURL:         p1URL,
		PathPrefix:      "",
		SessionHeader:   "X-Session-Id",
		RequestEncoding: "none",
		AuthHeader:      "Authorization",
		AuthScheme:      "Bearer",
		KeyFile:         key1Path,
		Model:           "deepseek-v4.1-flash-eco",
		CooldownSeconds: 60,
		ExtraHeaders:    map[string]string{"X-Provider": "open-design"},
	}
	p2 := config.Provider{
		Name:            "opencode-go",
		BaseURL:         p2URL,
		PathPrefix:      "/inference/go/openai",
		SessionHeader:   "X-Opencode-Session",
		RequestEncoding: "none",
		UsageURL:        "/usage",
		UsageKey:        "opencode",
		AuthHeader:      "Authorization",
		AuthScheme:      "Bearer",
		KeyFile:         key2Path,
		CooldownSeconds: 60,
		ExtraHeaders:    map[string]string{"X-Provider": "opencode-go"},
	}
	if opts.edit != nil {
		opts.edit(&p1, &p2)
	}
	cfg := &config.Config{
		ID:          "node-1",
		KeyID:       "node-1",
		SessionSalt: testSalt,
		Providers:   []config.Provider{p1, p2},
	}
	e, err := New(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func chatRequest(session string, body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if session != "" {
		req.Header.Set("X-Session-Id", session)
	}
	return req
}

func serveChat(e *Edge, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func gzipTest(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func ungzipTest(t *testing.T, b []byte) string {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	plain, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	return string(plain)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	old := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(old) })
	return buf
}

func fixedNow(t time.Time) func() time.Time { return func() time.Time { return t } }

func providerStatusesJSON(t *testing.T, e *Edge) string {
	t.Helper()
	raw, err := json.Marshal(e.ProviderStatuses())
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func findProvider(providers []map[string]any, name string) map[string]any {
	for _, p := range providers {
		if p["name"] == name {
			return p
		}
	}
	return nil
}

func statusMap(t *testing.T, e *Edge) map[string]map[string]any {
	t.Helper()
	raw, err := json.Marshal(e.ProviderStatuses())
	if err != nil {
		t.Fatal(err)
	}
	var list []map[string]any
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatal(err)
	}
	out := map[string]map[string]any{}
	for _, p := range list {
		name, _ := p["name"].(string)
		out[name] = p
	}
	return out
}

// A new session picks the first usable provider in priority order, receives
// that provider's own base URL/auth/headers/model, and never contacts the
// lower-priority provider or leaks its key.
func TestProviderPriorityRoutesToFirstUsableAndIsolatesKeys(t *testing.T) {
	p1 := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})

	rec := serveChat(e, chatRequest("sess-1", `{"model":"client-model","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("response = %d %q", rec.Code, rec.Body.String())
	}
	reqs1 := p1.requests()
	if len(reqs1) != 1 {
		t.Fatalf("provider 1 requests = %d, want 1", len(reqs1))
	}
	if got := p2.count(); got != 0 {
		t.Fatalf("lower-priority provider contacted %d times", got)
	}
	r := reqs1[0]
	if r.path != "/v1/chat/completions" {
		t.Fatalf("path = %q", r.path)
	}
	if got := r.header.Get("Authorization"); got != "Bearer "+testKeyOne {
		t.Fatalf("authorization = %q", got)
	}
	if got := r.header.Get("X-Session-Id"); got != "sess-1" {
		t.Fatalf("primary session header = %q", got)
	}
	if got := r.header.Get("X-Provider"); got != "open-design" {
		t.Fatalf("provider extra header = %q", got)
	}
	if strings.Contains(string(r.body), testKeyTwo) {
		t.Fatal("fallback key appeared in primary provider request")
	}
	var body map[string]any
	if err := json.Unmarshal(r.body, &body); err != nil {
		t.Fatal(err)
	}
	if body["model"] != "deepseek-v4.1-flash-eco" {
		t.Fatalf("rewritten model = %v", body["model"])
	}
	if body["stream"] != true {
		t.Fatalf("other JSON fields lost: %v", body)
	}

	states := statusMap(t, e)
	if states["open-design"]["active"] != true || states["open-design"]["usable"] != true ||
		states["open-design"]["order"] != float64(1) || states["open-design"]["selections"] != float64(1) {
		t.Fatalf("provider 1 status = %v", states["open-design"])
	}
	if states["opencode-go"]["active"] != false || states["opencode-go"]["usable"] != true ||
		states["opencode-go"]["order"] != float64(2) {
		t.Fatalf("provider 2 status = %v", states["opencode-go"])
	}
	active, fallback := e.ActiveProvider()
	if active != "open-design" || fallback != "" {
		t.Fatalf("active/fallback = %q/%q", active, fallback)
	}
	raw := providerStatusesJSON(t, e)
	if strings.Contains(raw, testKeyOne) || strings.Contains(raw, testKeyTwo) {
		t.Fatalf("status leaked a provider key: %s", raw)
	}
}

// Fallback uses the fallback provider's path prefix, auth, extra headers and
// session header; when it has no model its request keeps the client's model.
func TestProviderFallbackUsesItsOwnRouteAuthHeadersAndUnchangedModel(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(now))
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)

	rec := serveChat(e, chatRequest("sess-2", `{"model":"client-model","messages":[]}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 0 {
		t.Fatalf("weekly-full provider was contacted %d times", p1.count())
	}
	reqs := p2.requests()
	if len(reqs) != 1 {
		t.Fatalf("fallback requests = %d, want 1", len(reqs))
	}
	r := reqs[0]
	if r.path != "/inference/go/openai/v1/chat/completions" {
		t.Fatalf("fallback path = %q", r.path)
	}
	if got := r.header.Get("Authorization"); got != "Bearer "+testKeyTwo {
		t.Fatalf("fallback authorization = %q", got)
	}
	if strings.Contains(string(r.body), testKeyOne) || strings.Contains(r.header.Get("Authorization"), testKeyOne) {
		t.Fatal("primary key leaked to fallback provider")
	}
	if got := r.header.Get("X-Provider"); got != "opencode-go" {
		t.Fatalf("fallback extra header = %q", got)
	}
	if got := r.header.Get("X-Opencode-Session"); got != "sess-2" {
		t.Fatalf("fallback session header = %q, want sess-2", got)
	}
	var body map[string]any
	if err := json.Unmarshal(r.body, &body); err != nil {
		t.Fatal(err)
	}
	if body["model"] != "client-model" {
		t.Fatalf("client model changed for provider without model: %v", body["model"])
	}
}

func TestProviderModelRewriteWithGzipAndNonJSON(t *testing.T) {
	p1 := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) {
			p1.RequestEncoding = "gzip"
			p1.Model = "deepseek-v4.1-flash-eco"
			p2.Model = ""
		},
	})
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	e.SetNow(fixedNow(now))

	original := `{"model":"client-model","messages":[{"role":"user","content":"gz"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(gzipTest(t, original)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-Session-Id", "sess-gz")
	rec := serveChat(e, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body %q", rec.Code, rec.Body.String())
	}
	r1 := p1.requests()
	if len(r1) != 1 {
		t.Fatalf("provider 1 requests = %d", len(r1))
	}
	if r1[0].header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("outbound encoding = %q, want gzip", r1[0].header.Get("Content-Encoding"))
	}
	plain := ungzipTest(t, r1[0].body)
	var obj map[string]any
	if err := json.Unmarshal([]byte(plain), &obj); err != nil {
		t.Fatal(err)
	}
	if obj["model"] != "deepseek-v4.1-flash-eco" {
		t.Fatalf("rewritten model = %v", obj["model"])
	}

	// Fallback provider has no model: the gzipped client body is decoded once
	// and forwarded with its original model unchanged.
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(gzipTest(t, original)))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Content-Encoding", "gzip")
	req2.Header.Set("X-Session-Id", "sess-gz-2")
	rec = serveChat(e, req2)
	if rec.Code != http.StatusOK {
		t.Fatalf("fallback status = %d body %q", rec.Code, rec.Body.String())
	}
	r2 := p2.requests()
	if len(r2) != 1 {
		t.Fatalf("provider 2 requests = %d", len(r2))
	}
	if r2[0].header.Get("Content-Encoding") != "" {
		t.Fatalf("fallback carried Content-Encoding %q", r2[0].header.Get("Content-Encoding"))
	}
	if string(r2[0].body) != original {
		t.Fatalf("fallback body = %q, want %q", r2[0].body, original)
	}

	// Non-JSON bodies pass through unchanged even when a model is configured.
	p3 := newFakeUpstream(t, http.StatusOK, `ok`)
	e2 := newMultiProviderEdge(t, p3.srv.URL, p2.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) { p1.RequestEncoding = "none"; p1.Model = "forced-model" },
	})
	req3 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("not json at all"))
	req3.Header.Set("Content-Type", "text/plain")
	rec = serveChat(e2, req3)
	if rec.Code != http.StatusOK {
		t.Fatalf("non-JSON status = %d", rec.Code)
	}
	if got := string(p3.requests()[0].body); got != "not json at all" {
		t.Fatalf("non-JSON body = %q", got)
	}
	// JSON array is not an object and is left unchanged.
	req4 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`["a","b"]`))
	req4.Header.Set("Content-Type", "application/json")
	_ = serveChat(e2, req4)
	if got := string(p3.requests()[1].body); got != `["a","b"]` {
		t.Fatalf("JSON array body = %q", got)
	}
}

func TestWeeklyFullSkipsFallbackStatusLogsAndReset(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(now))
	logs := captureLogs(t)

	snap100 := meter.Snapshot{
		Rolling:   meter.Window{Percent: 10},
		Weekly:    meter.Window{Percent: 100},
		Monthly:   meter.Window{Percent: 40},
		FetchedAt: now,
	}
	e.SetProviderUsage("open-design", snap100, nil)
	states := statusMap(t, e)
	if states["open-design"]["weeklyFull"] != true || states["open-design"]["usable"] != false ||
		states["open-design"]["reason"] != "weekly_full" {
		t.Fatalf("provider 1 status = %v", states["open-design"])
	}

	rec := serveChat(e, chatRequest("sess-week-1", `{"model":"m"}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 0 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d, want 0/1", p1.count(), p2.count())
	}
	active, fallback := e.ActiveProvider()
	if active != "opencode-go" || fallback != "weekly_full" {
		t.Fatalf("active/fallback = %q/%q", active, fallback)
	}
	states = statusMap(t, e)
	if states["opencode-go"]["active"] != true || states["opencode-go"]["fallbackReason"] != "weekly_full" ||
		states["open-design"]["weeklyFull"] != true || states["open-design"]["usable"] != false {
		t.Fatalf("statuses = %v", states)
	}
	logText := logs.String()
	for _, want := range []string{"open-design", "opencode-go", "weekly_full"} {
		if !strings.Contains(logText, want) {
			t.Fatalf("logs missing %q: %s", want, logText)
		}
	}

	// Weekly window resets: new sessions pick provider 1 again and status clears.
	e.SetProviderUsage("open-design", meter.Snapshot{
		Rolling:   meter.Window{Percent: 10},
		Weekly:    meter.Window{Percent: 5},
		Monthly:   meter.Window{Percent: 40},
		FetchedAt: now,
	}, nil)
	rec = serveChat(e, chatRequest("sess-week-2", `{"model":"m"}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("after reset response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("requests after reset = p1:%d p2:%d", p1.count(), p2.count())
	}
	states = statusMap(t, e)
	if states["open-design"]["weeklyFull"] != false || states["open-design"]["usable"] != true ||
		states["open-design"]["active"] != true {
		t.Fatalf("provider 1 after reset = %v", states["open-design"])
	}
	active, fallback = e.ActiveProvider()
	if active != "open-design" || fallback != "" {
		t.Fatalf("active/fallback after reset = %q/%q", active, fallback)
	}
	if !strings.Contains(logs.String(), "weekly_window_reset") {
		t.Fatalf("logs missing recovery: %s", logs.String())
	}
}

func TestWeeklyFullVariantsAndNonTriggers(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		snap meter.Snapshot
		skip bool
	}{
		{"exhausted status", meter.Snapshot{Weekly: meter.Window{Status: "exhausted"}, FetchedAt: now}, true},
		{"zero remaining", meter.Snapshot{Weekly: meter.Window{Percent: 30, Remaining: func() *float64 { z := 0.0; return &z }()}, FetchedAt: now}, true},
		{"weekly 99 not full", meter.Snapshot{Weekly: meter.Window{Percent: 99}, Monthly: meter.Window{Percent: 100}, FetchedAt: now}, false},
		{"missing weekly not full", meter.Snapshot{Monthly: meter.Window{Percent: 100}, FetchedAt: now}, false},
		{"low headroom monthly does not trigger", meter.Snapshot{Weekly: meter.Window{Percent: 50}, Monthly: meter.Window{Percent: 100}, FetchedAt: now}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusOK, `p1`)
			p2 := newFakeUpstream(t, http.StatusOK, `p2`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(now))
			e.SetProviderUsage("open-design", tc.snap, nil)
			rec := serveChat(e, chatRequest("sess", `{"model":"m"}`))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d", rec.Code)
			}
			if tc.skip {
				if p1.count() != 0 || p2.count() != 1 {
					t.Fatalf("requests = p1:%d p2:%d, want skip to p2", p1.count(), p2.count())
				}
				if states := statusMap(t, e); states["open-design"]["reason"] != "weekly_full" {
					t.Fatalf("status = %v", states["open-design"])
				}
			} else if p1.count() != 1 || p2.count() != 0 {
				t.Fatalf("requests = p1:%d p2:%d, want p1", p1.count(), p2.count())
			}
		})
	}

	// A stale weekly-100 snapshot no longer triggers fallback.
	p1 := newFakeUpstream(t, http.StatusOK, `p1`)
	p2 := newFakeUpstream(t, http.StatusOK, `p2`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	cur := now
	e.SetNow(func() time.Time { return cur })
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	cur = now.Add(301 * time.Second)
	if states := statusMap(t, e); states["open-design"]["weeklyFull"] != false || states["open-design"]["usable"] != true {
		t.Fatalf("stale snapshot status = %v", states["open-design"])
	}
	serveChat(e, chatRequest("sess-stale", `{"model":"m"}`))
	if p1.count() != 1 {
		t.Fatalf("stale weekly snapshot skipped provider 1")
	}
}

func TestRateLimitTransparentRetryCooldownAndRecovery(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"rate_limit_error","message":"rate limit exceeded"}}`)
	p1.setRetryAfter("120")
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	// Use a generic provider name here: the open-design name has its own
	// five-hour block, while this test exercises the existing per-provider
	// cooldown and recovery behavior.
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) { p1.Name = "provider-a" },
	})
	e.SetNow(func() time.Time { return now })
	logs := captureLogs(t)

	body := `{"model":"client-model","messages":[{"role":"user","content":"hello"}]}`
	rec := serveChat(e, chatRequest("sess-429", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("transparent retry response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d, want 1/1", p1.count(), p2.count())
	}
	if got := p2.requests()[0].body; string(got) != `{"model":"client-model","messages":[{"role":"user","content":"hello"}]}` {
		t.Fatalf("retried body = %q", got)
	}
	states := statusMap(t, e)
	p1s, p2s := states["provider-a"], states["opencode-go"]
	if p1s["cooling"] != true || p1s["usable"] != false || p1s["reason"] != "rate_limited" ||
		p1s["cooldownUntil"] != base.Add(120*time.Second).Format(time.RFC3339) {
		t.Fatalf("provider 1 after 429 = %v", p1s)
	}
	if p2s["active"] != true || p2s["fallbackReason"] != "rate_limited" || p2s["usable"] != true {
		t.Fatalf("provider 2 after fallback = %v", p2s)
	}
	active, fallback := e.ActiveProvider()
	if active != "opencode-go" || fallback != "rate_limited" {
		t.Fatalf("active/fallback = %q/%q", active, fallback)
	}
	if !strings.Contains(logs.String(), "rate_limited") || !strings.Contains(logs.String(), "provider-a") {
		t.Fatalf("logs = %s", logs.String())
	}

	// Same session sticks to the fallback while it is usable; provider 1 is not
	// contacted even though it is first priority.
	serveChat(e, chatRequest("sess-429", body))
	if p1.count() != 1 || p2.count() != 2 {
		t.Fatalf("requests after sticky turn = p1:%d p2:%d", p1.count(), p2.count())
	}

	// After the Retry-After deadline provider 1 is usable again; the existing
	// session still stays on fallback until a cold point.
	p1.set(http.StatusOK, `{"provider":"open-design"}`)
	now = base.Add(121 * time.Second)
	serveChat(e, chatRequest("sess-429", body))
	if p1.count() != 1 || p2.count() != 3 {
		t.Fatalf("requests while sticky fallback = p1:%d p2:%d", p1.count(), p2.count())
	}
	states = statusMap(t, e)
	if states["provider-a"]["cooling"] != false || states["provider-a"]["usable"] != true ||
		states["provider-a"]["cooldownUntil"] != nil {
		t.Fatalf("provider 1 after cooldown expiry = %v", states["provider-a"])
	}
	if states["opencode-go"]["active"] != true {
		t.Fatalf("sticky fallback became inactive: %v", states["opencode-go"])
	}

	// A new session re-evaluates priority and selects provider 1 again.
	rec = serveChat(e, chatRequest("sess-429-new", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("new session response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 2 || p2.count() != 3 {
		t.Fatalf("requests after new session = p1:%d p2:%d", p1.count(), p2.count())
	}
	states = statusMap(t, e)
	if states["provider-a"]["active"] != true || states["provider-a"]["usable"] != true {
		t.Fatalf("provider 1 after recovery = %v", states["provider-a"])
	}
	if !strings.Contains(logs.String(), "recovery") {
		t.Fatalf("logs missing recovery: %s", logs.String())
	}
}

func TestRateLimitUsesConfiguredCooldownWhenRetryAfterInvalidOrMissing(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		configured int
		retryAfter string
		want       time.Duration
	}{
		{"default 60s", 60, "", 60 * time.Second},
		{"configured 5s", 5, "", 5 * time.Second},
		{"invalid retry-after falls back", 7, "soon", 7 * time.Second},
		{"valid retry-after shorter than configured", 60, "3", 3 * time.Second},
		{"http-date retry-after", 60, base.Add(45 * time.Second).Format(http.TimeFormat), 45 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, `rate limited`)
			if tc.retryAfter != "" {
				p1.setRetryAfter(tc.retryAfter)
			}
			p2 := newFakeUpstream(t, http.StatusOK, `ok`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{
				edit: func(p1, p2 *config.Provider) { p1.CooldownSeconds = tc.configured },
			})
			e.SetNow(fixedNow(base))
			rec := serveChat(e, chatRequest("sess", `{"model":"m"}`))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d body %q", rec.Code, rec.Body.String())
			}
			states := statusMap(t, e)
			want := base.Add(tc.want).Format(time.RFC3339)
			if states["open-design"]["cooldownUntil"] != want {
				t.Fatalf("cooldownUntil = %v, want %s", states["open-design"]["cooldownUntil"], want)
			}
		})
	}
}

func TestAllUnavailable429PassThroughAndReadable503(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"},"provider":"p1"}`)
	p2 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"},"provider":"p2"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(base))

	// Both providers 429 on the same buffered request: the last upstream 429
	// is passed through and both are recorded cooling.
	rec := serveChat(e, chatRequest("sess-all-429", `{"model":"m"}`))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429 body %q", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"provider":"p2"`) {
		t.Fatalf("last 429 body = %q, want p2", rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d", p1.count(), p2.count())
	}
	states := statusMap(t, e)
	if states["open-design"]["cooling"] != true || states["opencode-go"]["cooling"] != true ||
		states["open-design"]["reason"] != "rate_limited" || states["opencode-go"]["reason"] != "rate_limited" {
		t.Fatalf("statuses = %v", states)
	}

	// With both providers cooling, a new request returns a readable 503 naming
	// both providers/reasons without dialing either upstream.
	rec = serveChat(e, chatRequest("sess-all-503", `{"model":"m"}`))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("all-cooling status = %d body %q", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{"no provider is available", "open-design", "opencode-go", "rate_limited"} {
		if !strings.Contains(body, want) {
			t.Fatalf("503 body %q missing %q", body, want)
		}
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("all-cooling request dialed upstream: p1:%d p2:%d", p1.count(), p2.count())
	}

	// Both weekly-full before sending: 503 names both, no upstream dial.
	o1 := newFakeUpstream(t, http.StatusOK, `ok1`)
	o2 := newFakeUpstream(t, http.StatusOK, `ok2`)
	e2 := newMultiProviderEdge(t, o1.srv.URL, o2.srv.URL, multiEdgeOptions{})
	e2.SetNow(fixedNow(base))
	e2.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: base}, nil)
	e2.SetProviderUsage("opencode-go", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: base}, nil)
	rec = serveChat(e2, chatRequest("sess-full", `{"model":"m"}`))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("all-weekly-full status = %d body %q", rec.Code, rec.Body.String())
	}
	for _, want := range []string{"open-design", "opencode-go", "weekly_full"} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("503 body %q missing %q", rec.Body.String(), want)
		}
	}
	if o1.count() != 0 || o2.count() != 0 {
		t.Fatalf("all-weekly-full dialed upstream: %d/%d", o1.count(), o2.count())
	}

	// Weekly-full primary plus a 429 from the fallback: no usable retry exists,
	// so the fallback's 429 passes through; a later request gets a readable 503
	// naming the weekly-full and cooling reasons.
	o3 := newFakeUpstream(t, http.StatusOK, `ok3`)
	o4 := newFakeUpstream(t, http.StatusTooManyRequests, `fallback-429`)
	e3 := newMultiProviderEdge(t, o3.srv.URL, o4.srv.URL, multiEdgeOptions{})
	e3.SetNow(fixedNow(base))
	e3.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: base}, nil)
	rec = serveChat(e3, chatRequest("sess-mixed", `{"model":"m"}`))
	if rec.Code != http.StatusTooManyRequests || rec.Body.String() != "fallback-429" {
		t.Fatalf("mixed exhaustion response = %d %q", rec.Code, rec.Body.String())
	}
	if o3.count() != 0 || o4.count() != 1 {
		t.Fatalf("mixed requests = %d/%d", o3.count(), o4.count())
	}
	rec = serveChat(e3, chatRequest("sess-mixed-2", `{"model":"m"}`))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("mixed all-unavailable status = %d body %q", rec.Code, rec.Body.String())
	}
	for _, want := range []string{"open-design", "weekly_full", "opencode-go", "rate_limited"} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("mixed 503 body %q missing %q", rec.Body.String(), want)
		}
	}
	if o4.count() != 1 {
		t.Fatalf("mixed all-unavailable dialed fallback again: %d", o4.count())
	}
}

func TestSessionStickinessColdPointAndCompactionRehoming(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p1 := newFakeUpstream(t, http.StatusOK, `p1`)
	p2 := newFakeUpstream(t, http.StatusOK, `p2`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(func() time.Time { return now })
	logs := captureLogs(t)

	small := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	serveChat(e, chatRequest("sess-A", small))
	if p1.count() != 1 || p2.count() != 0 {
		t.Fatalf("initial requests = p1:%d p2:%d", p1.count(), p2.count())
	}

	// Force fallback to provider 2 and recover provider 1.
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	serveChat(e, chatRequest("sess-A", small))
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("fallback requests = p1:%d p2:%d", p1.count(), p2.count())
	}
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 5}, FetchedAt: now}, nil)

	// Existing fallback session sticks to provider 2 even after provider 1 recovers.
	serveChat(e, chatRequest("sess-A", small))
	if p1.count() != 1 || p2.count() != 2 {
		t.Fatalf("sticky fallback requests = p1:%d p2:%d", p1.count(), p2.count())
	}
	active, fallback := e.ActiveProvider()
	if active != "opencode-go" || fallback != "weekly_full" {
		t.Fatalf("sticky active/fallback = %q/%q", active, fallback)
	}

	// A new session is a cold point and picks provider 1 again.
	serveChat(e, chatRequest("sess-B", small))
	if p1.count() != 2 || p2.count() != 2 {
		t.Fatalf("new session requests = p1:%d p2:%d", p1.count(), p2.count())
	}

	// A new conversation under the same affinity is its own cold point while
	// the old conversation stays on its provider.
	reqNewConv := chatRequest("sess-D", small)
	reqNewConv.Header.Set("X-Opencode-Session-Id", "conv-1")
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	serveChat(e, reqNewConv)
	if p2.count() != 3 {
		t.Fatalf("new conversation fallback p2 = %d", p2.count())
	}
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 5}, FetchedAt: now}, nil)
	reqNewConv2 := chatRequest("sess-D", small)
	reqNewConv2.Header.Set("X-Opencode-Session-Id", "conv-1")
	serveChat(e, reqNewConv2)
	if p1.count() != 2 || p2.count() != 4 {
		t.Fatalf("conv-1 sticky requests = p1:%d p2:%d", p1.count(), p2.count())
	}
	reqConv2 := chatRequest("sess-D", small)
	reqConv2.Header.Set("X-Opencode-Session-Id", "conv-2")
	serveChat(e, reqConv2)
	if p1.count() != 3 || p2.count() != 4 {
		t.Fatalf("conv-2 cold point requests = p1:%d p2:%d", p1.count(), p2.count())
	}

	// Compaction (context collapses >50%) on a fallback session re-homes to the
	// preferred provider, while a non-compacted turn on it stays on provider 2.
	big := `{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("x", 4000) + `"}]}`
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	serveChat(e, chatRequest("sess-C", big))
	if p2.count() != 5 {
		t.Fatalf("sess-C fallback p2 = %d", p2.count())
	}
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 5}, FetchedAt: now}, nil)
	serveChat(e, chatRequest("sess-C", big))
	if p2.count() != 6 || p1.count() != 3 {
		t.Fatalf("sess-C sticky before compaction = p1:%d p2:%d", p1.count(), p2.count())
	}
	serveChat(e, chatRequest("sess-C", small))
	if p1.count() != 4 || p2.count() != 6 {
		t.Fatalf("sess-C post-compaction requests = p1:%d p2:%d", p1.count(), p2.count())
	}
	active, fallback = e.ActiveProvider()
	if active != "open-design" || fallback != "" {
		t.Fatalf("post-compaction active/fallback = %q/%q", active, fallback)
	}
	if !strings.Contains(logs.String(), "compaction") || !strings.Contains(logs.String(), "recovery") {
		t.Fatalf("logs missing compaction/recovery: %s", logs.String())
	}
	if p2.count() != 6 {
		t.Fatalf("non-compacted sess-A should stay on provider 2; p2=%d", p2.count())
	}
	serveChat(e, chatRequest("sess-A", small))
	if p1.count() != 4 || p2.count() != 7 {
		t.Fatalf("sess-A remained sticky? p1:%d p2:%d", p1.count(), p2.count())
	}
}

func TestPerProviderUsageIsolationAndErrors(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusOK, `p1`)
	p2 := newFakeUpstream(t, http.StatusOK, `p2`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(now))

	snap1 := meter.Snapshot{
		Rolling:   meter.Window{Percent: 11},
		Weekly:    meter.Window{Percent: 22},
		Monthly:   meter.Window{Percent: 33, ResetsAt: now.Add(24 * time.Hour)},
		FetchedAt: now,
	}
	snap2 := meter.Snapshot{
		Rolling:   meter.Window{Percent: 44},
		Weekly:    meter.Window{Percent: 55},
		Monthly:   meter.Window{Percent: 66, ResetsAt: now.Add(48 * time.Hour)},
		FetchedAt: now,
	}
	e.SetProviderUsage("open-design", snap1, nil)
	e.SetProviderUsage("opencode-go", snap2, nil)
	states := statusMap(t, e)
	if h := states["open-design"]["headroom"].(float64); h < 0.669 || h > 0.671 {
		t.Fatalf("provider 1 headroom = %v, want 0.67", h)
	}
	if h := states["opencode-go"]["headroom"].(float64); h < 0.339 || h > 0.341 {
		t.Fatalf("provider 2 headroom = %v, want 0.34", h)
	}
	if states["open-design"]["ok"] != true || states["open-design"]["fresh"] != true ||
		states["opencode-go"]["ok"] != true || states["opencode-go"]["fresh"] != true {
		t.Fatalf("snapshot flags = %v / %v", states["open-design"], states["opencode-go"])
	}
	if states["open-design"]["windows"].(map[string]any)["weekly"].(map[string]any)["percent"] != float64(22) ||
		states["opencode-go"]["windows"].(map[string]any)["weekly"].(map[string]any)["percent"] != float64(55) {
		t.Fatalf("windows not independent: %v / %v", states["open-design"], states["opencode-go"])
	}

	// A failed fetch on provider 1 records its error while keeping its prior
	// snapshot, and leaves provider 2's snapshot untouched.
	e.SetProviderUsage("open-design", meter.Snapshot{}, errors.New("usage: 500 upstream exploded"))
	states = statusMap(t, e)
	if !strings.Contains(states["open-design"]["error"].(string), "500 upstream exploded") {
		t.Fatalf("provider 1 error = %v", states["open-design"]["error"])
	}
	if h := states["open-design"]["headroom"].(float64); h < 0.669 || h > 0.671 || states["open-design"]["ok"] != true {
		t.Fatalf("provider 1 snapshot lost on error: %v", states["open-design"])
	}
	// A usage endpoint failure does not trigger weekly fallback.
	if states["open-design"]["usable"] != true {
		t.Fatalf("provider 1 unusable on usage error: %v", states["open-design"])
	}
	if states["opencode-go"]["error"] != nil {
		t.Fatalf("provider 2 corrupted by provider 1 failure: %v", states["opencode-go"])
	}
	if h := states["opencode-go"]["headroom"].(float64); h < 0.339 || h > 0.341 {
		t.Fatalf("provider 2 headroom corrupted: %v", h)
	}

	// Provider 2 failing does not touch provider 1's recovered snapshot.
	e.SetProviderUsage("open-design", snap1, nil)
	e.SetProviderUsage("opencode-go", meter.Snapshot{}, errors.New("usage: timeout"))
	states = statusMap(t, e)
	if states["opencode-go"]["error"] != "usage: timeout" {
		t.Fatalf("provider 2 failure = %v", states["opencode-go"])
	}
	if h := states["opencode-go"]["headroom"].(float64); h < 0.339 || h > 0.341 {
		t.Fatalf("provider 2 snapshot lost on error: %v", h)
	}
	if states["open-design"]["error"] != nil {
		t.Fatalf("provider 1 corrupted by provider 2 failure: %v", states["open-design"])
	}
	if h := states["open-design"]["headroom"].(float64); h < 0.669 || h > 0.671 {
		t.Fatalf("provider 1 headroom corrupted: %v", h)
	}
}

func TestProviderSecretsNeverLeakToLogsStatusOrOtherProviders(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `429 primary`)
	p2 := newFakeUpstream(t, http.StatusTooManyRequests, `429 fallback`)
	p1key := "sk-LEAKCHECK-PRIMARY-aaa111"
	p2key := "sk-LEAKCHECK-FALLBACK-bbb222"
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{keyOne: p1key, keyTwo: p2key})
	e.SetNow(fixedNow(base))
	logs := captureLogs(t)

	rec := serveChat(e, chatRequest("sess-secret", `{"model":"m","messages":[]}`))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d", rec.Code)
	}
	// All unavailable now: 503 body must not contain either key.
	rec503 := serveChat(e, chatRequest("sess-secret-2", `{"model":"m"}`))
	if rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("503 status = %d", rec503.Code)
	}
	// Exercise a usage error and a status read too.
	e.SetProviderUsage("open-design", meter.Snapshot{}, errors.New("usage endpoint failed"))
	statusJSON := providerStatusesJSON(t, e)
	logText := logs.String()
	body429 := rec.Body.String()
	body503 := rec503.Body.String()
	for _, secret := range []string{p1key, p2key} {
		if strings.Contains(logText, secret) {
			t.Fatalf("log leaked key %q", secret)
		}
		if strings.Contains(statusJSON, secret) {
			t.Fatalf("status leaked key %q", secret)
		}
		if strings.Contains(body429, secret) || strings.Contains(body503, secret) {
			t.Fatalf("error body leaked key %q", secret)
		}
	}
	for _, r := range p1.requests() {
		if strings.Contains(string(r.body), p2key) || strings.Contains(headerText(r.header), p2key) {
			t.Fatal("provider 2 key appeared in provider 1 request")
		}
		if !strings.Contains(r.header.Get("Authorization"), p1key) {
			t.Fatalf("provider 1 request missing its own key: %q", r.header.Get("Authorization"))
		}
	}
	for _, r := range p2.requests() {
		if strings.Contains(string(r.body), p1key) || strings.Contains(headerText(r.header), p1key) {
			t.Fatal("provider 1 key appeared in provider 2 request")
		}
		if !strings.Contains(r.header.Get("Authorization"), p2key) {
			t.Fatalf("provider 2 request missing its own key: %q", r.header.Get("Authorization"))
		}
	}
}

func headerText(h http.Header) string {
	var b strings.Builder
	for k, vv := range h {
		for _, v := range vv {
			b.WriteString(k)
			b.WriteString(": ")
			b.WriteString(v)
			b.WriteString("\n")
		}
	}
	return b.String()
}

func TestProviderSealedKeyIsReadAndUsed(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusOK, `p1`)
	p2 := newFakeUpstream(t, http.StatusOK, `p2`)
	sealedKey := "sk-sealed-provider-key-999"
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{
		keyTwo:     sealedKey,
		sealedTwo:  true,
		passphrase: "passphrase-for-test",
	})
	e.SetNow(fixedNow(now))
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	rec := serveChat(e, chatRequest("sess-sealed", `{"model":"m"}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `p2` {
		t.Fatalf("response = %d %q", rec.Code, rec.Body.String())
	}
	if got := p2.requests()[0].header.Get("Authorization"); got != "Bearer "+sealedKey {
		t.Fatalf("sealed key auth = %q", got)
	}
}

// On a relayed request, every session header is derived for this key, and a
// fallback provider with a different session header receives its own derived id.
func TestProviderFallbackOnRelayedRequestDerivesItsSessionHeader(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusOK, `p1`)
	p2 := newFakeUpstream(t, http.StatusOK, `p2`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(now))
	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	req := chatRequest("", `{"model":"m"}`)
	req = req.WithContext(tunnel.WithRelayed(req.Context()))
	req.Header.Set("X-Session-Id", "sess-relayed")
	rec := serveChat(e, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body %q", rec.Code, rec.Body.String())
	}
	got := p2.requests()[0].header.Get("X-Opencode-Session")
	if got == "" || got == "sess-relayed" {
		t.Fatalf("fallback relayed session header = %q; want a derived id", got)
	}
	want := e.upstreamSession("sess-relayed", true)
	if got != want {
		t.Fatalf("derived fallback header = %q, want %q", got, want)
	}
	if p2.requests()[0].header.Get("X-Session-Id") != want {
		t.Fatalf("rewritten primary header = %q, want %q", p2.requests()[0].header.Get("X-Session-Id"), want)
	}
}

// A gzipped client request is decoded once, then the same buffered request is
// transparently retried on the fallback provider after a 429 without double
// encoding or model corruption.
func TestRateLimitTransparentRetryWithGzippedRequest(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"rate_limit_error"}}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{
		edit: func(p1, p2 *config.Provider) {
			p1.RequestEncoding = "gzip"
			p1.Model = "deepseek-v4.1-flash-eco"
			p2.RequestEncoding = "none"
			p2.Model = ""
		},
	})
	e.SetNow(fixedNow(now))

	original := `{"model":"client-model","messages":[{"role":"user","content":"retry me"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(gzipTest(t, original)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-Session-Id", "sess-gz-429")
	rec := serveChat(e, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d, want 1/1", p1.count(), p2.count())
	}
	r1 := p1.requests()[0]
	if r1.header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("provider 1 encoding = %q, want gzip", r1.header.Get("Content-Encoding"))
	}
	if plain := ungzipTest(t, r1.body); !strings.Contains(plain, `"model":"deepseek-v4.1-flash-eco"`) {
		t.Fatalf("provider 1 body = %q", plain)
	}
	r2 := p2.requests()[0]
	if r2.header.Get("Content-Encoding") != "" {
		t.Fatalf("provider 2 inherited gzip encoding: %q", r2.header.Get("Content-Encoding"))
	}
	if string(r2.body) != original {
		t.Fatalf("provider 2 retried body = %q, want %q", r2.body, original)
	}
}

// Only 429 triggers provider fallback: an ordinary upstream error stays on the
// selected provider and is passed through.
func TestUpstream500DoesNotFallBackToProviderTwo(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusBadGateway, `upstream said no`)
	p2 := newFakeUpstream(t, http.StatusOK, `p2`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(now))
	rec := serveChat(e, chatRequest("sess-500", `{"model":"m"}`))
	if rec.Code != http.StatusBadGateway || rec.Body.String() != "upstream said no" {
		t.Fatalf("response = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 0 {
		t.Fatalf("requests = p1:%d p2:%d, want no provider fallback on 502", p1.count(), p2.count())
	}
}

func large429Upstream(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Header().Set("X-Upstream-Marker", "large-429")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func newLegacyTestEdge(t *testing.T, baseURL string) *Edge {
	t.Helper()
	dir := t.TempDir()
	keyPath := writeTestKey(t, dir, "legacy.key", testKeyOne)
	cfg := &config.Config{
		ID:          "node-1",
		KeyID:       "node-1",
		SessionSalt: testSalt,
		KeyFile:     keyPath,
		Provider: config.Provider{
			Name:            "upstream",
			BaseURL:         baseURL,
			SessionHeader:   "X-Session-Id",
			RequestEncoding: "none",
			AuthHeader:      "Authorization",
			AuthScheme:      "Bearer",
		},
	}
	e, err := New(cfg, testKeyOne)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// A last or only provider's 429 passes its complete body and upstream headers
// through, even when the body is larger than the old 8 KiB peek.
func TestLast429PassesThroughLargeBody(t *testing.T) {
	big := `{"error":{"type":"rate_limit_error","message":"` + strings.Repeat("a", 12000) + `"}}`
	if len(big) <= 8<<10 {
		t.Fatalf("test body len = %d, want > 8 KiB", len(big))
	}
	up := large429Upstream(t, big)
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	wantLen := strconv.Itoa(len(big))

	checkRecorder := func(t *testing.T, rec *httptest.ResponseRecorder) {
		t.Helper()
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429 body %q", rec.Code, rec.Body.String())
		}
		if rec.Body.String() != big {
			t.Fatalf("429 body len = %d, want %d", rec.Body.Len(), len(big))
		}
		if got := rec.Header().Get("Content-Length"); got != wantLen {
			t.Fatalf("Content-Length = %q, want %q", got, wantLen)
		}
		if got := rec.Header().Get("X-Upstream-Marker"); got != "large-429" {
			t.Fatalf("upstream marker header = %q", got)
		}
	}
	serveThroughHTTP := func(t *testing.T, e *Edge, session string) {
		t.Helper()
		srv := httptest.NewServer(e)
		t.Cleanup(srv.Close)
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Session-Id", session)
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("client request: %v", err)
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			t.Fatalf("reading 429 response: %v", readErr)
		}
		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", resp.StatusCode)
		}
		if string(body) != big {
			t.Fatalf("429 body len = %d, want %d", len(body), len(big))
		}
		if resp.ContentLength != int64(len(big)) || resp.Header.Get("Content-Length") != wantLen {
			t.Fatalf("Content-Length = %d/%q, want %d", resp.ContentLength, resp.Header.Get("Content-Length"), len(big))
		}
		if got := resp.Header.Get("X-Upstream-Marker"); got != "large-429" {
			t.Fatalf("upstream marker header = %q", got)
		}
	}

	t.Run("legacy single provider recorder and client", func(t *testing.T) {
		e := newLegacyTestEdge(t, up.URL)
		rec := serveChat(e, chatRequest("sess-429-large-legacy", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		checkRecorder(t, rec)
		fresh := newLegacyTestEdge(t, up.URL)
		serveThroughHTTP(t, fresh, "sess-429-large-legacy-http")
	})

	t.Run("multi provider last 429 recorder and client", func(t *testing.T) {
		p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"rate_limit_error","message":"p1"}}`)
		e := newMultiProviderEdge(t, p1.srv.URL, up.URL, multiEdgeOptions{})
		e.SetNow(fixedNow(now))
		rec := serveChat(e, chatRequest("sess-429-large-multi", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		checkRecorder(t, rec)

		p1b := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"rate_limit_error","message":"p1"}}`)
		e2 := newMultiProviderEdge(t, p1b.srv.URL, up.URL, multiEdgeOptions{})
		e2.SetNow(fixedNow(now))
		serveThroughHTTP(t, e2, "sess-429-large-multi-http")
	})
}

// A slow or stalled 429 body from a higher-priority provider must not delay
// the transparent retry on the next provider: the cooldown is recorded and the
// body is dropped without reading it to the end.
func TestSlow429FallsBackPromptly(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	hits := atomic.Int32{}
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(1<<30))
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write(bytes.Repeat([]byte("x"), 8<<10))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		unblock()
		slow.Close()
	})
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, slow.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(base))
	logs := captureLogs(t)

	type outcome struct {
		rec *httptest.ResponseRecorder
	}
	done := make(chan outcome, 1)
	go func() {
		done <- outcome{rec: serveChat(e, chatRequest("sess-slow-429", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`))}
	}()
	var got outcome
	select {
	case got = <-done:
	case <-time.After(2 * time.Second):
		unblock()
		t.Fatal("request blocked on slow 429 body instead of falling back")
	}
	if got.rec.Code != http.StatusOK || got.rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("response = %d %q", got.rec.Code, got.rec.Body.String())
	}
	if hits.Load() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d, want 1/1", hits.Load(), p2.count())
	}
	states := statusMap(t, e)
	p1s := states["open-design"]
	if p1s["cooling"] != true || p1s["usable"] != false || p1s["reason"] != "rate_limited" ||
		p1s["cooldownUntil"] != base.Add(60*time.Second).Format(time.RFC3339) {
		t.Fatalf("provider 1 after slow 429 = %v", p1s)
	}
	if states["opencode-go"]["active"] != true || states["opencode-go"]["fallbackReason"] != "rate_limited" {
		t.Fatalf("provider 2 after fallback = %v", states["opencode-go"])
	}
	if !strings.Contains(logs.String(), "rate_limited") {
		t.Fatalf("logs missing rate_limited: %s", logs.String())
	}
}

// patternWriter discards a passed-through response while verifying every byte
// at its offset.
type patternWriter struct {
	header   http.Header
	status   int
	total    int64
	mismatch bool
	aLen     int64
}

func newPatternWriter(aLen int64) *patternWriter {
	return &patternWriter{
		header: make(http.Header),
		aLen:   aLen,
	}
}

func (w *patternWriter) Header() http.Header { return w.header }

func (w *patternWriter) WriteHeader(code int) { w.status = code }

func (w *patternWriter) Write(p []byte) (int, error) {
	start := w.total
	for i, b := range p {
		want := byte('a')
		if start+int64(i) >= w.aLen {
			want = 'b'
		}
		if b != want {
			w.mismatch = true
		}
	}
	w.total += int64(len(p))
	return len(p), nil
}

// A last provider's very large 429 body passes through intact with bounded
// memory (spooled to a temporary file above the in-memory cap) and keeps its
// headers and Content-Length, including to a real HTTP client.
func TestLast429LargeBodyStreamsWithBoundedMemory(t *testing.T) {
	const total = 4 << 20
	aLen := int64(maxBuffered429Body + 64<<10)
	probe := newPatternWriter(aLen)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(total))
		w.Header().Set("X-Upstream-Marker", "huge-429")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write(bytes.Repeat([]byte("a"), int(aLen)))
		_, _ = w.Write(bytes.Repeat([]byte("b"), total-int(aLen)))
	}))
	t.Cleanup(up.Close)

	e := newLegacyTestEdge(t, up.URL)
	e.ServeHTTP(probe, chatRequest("sess-huge-429", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	if probe.status != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", probe.status)
	}
	if probe.total != int64(total) || probe.mismatch {
		t.Fatalf("passed-through body total = %d mismatch = %v, want %d intact", probe.total, probe.mismatch, total)
	}
	if got := probe.Header().Get("Content-Length"); got != strconv.Itoa(total) {
		t.Fatalf("Content-Length = %q, want %d", got, total)
	}
	if got := probe.Header().Get("X-Upstream-Marker"); got != "huge-429" {
		t.Fatalf("upstream marker header = %q", got)
	}

	t.Run("bounded memory spool and cleanup", func(t *testing.T) {
		payload := bytes.Repeat([]byte("s"), 2<<20)
		resp := &http.Response{
			StatusCode:    http.StatusTooManyRequests,
			Header:        http.Header{"Content-Type": {"application/json"}, "Content-Length": {strconv.Itoa(len(payload))}},
			Body:          io.NopCloser(bytes.NewReader(payload)),
			ContentLength: int64(len(payload)),
		}
		p := &providerRuntime{cfg: config.Provider{Name: "upstream"}}
		fail := captureLast429(p, resp, func() {})
		if len(fail.body) > maxBuffered429Body {
			t.Fatalf("in-memory 429 prefix = %d bytes, want <= %d", len(fail.body), maxBuffered429Body)
		}
		if fail.spool == nil {
			t.Fatal("large 429 body did not spill to a temporary file")
		}
		if fail.length != int64(len(payload)) || !fail.complete {
			t.Fatalf("captured length/completeness = %d/%v, want %d/true", fail.length, fail.complete, len(payload))
		}
		spoolName := fail.spool.Name()
		if _, err := os.Stat(spoolName); err != nil {
			t.Fatalf("spool file missing before release: %v", err)
		}
		fail.release()
		if _, err := os.Stat(spoolName); !os.IsNotExist(err) {
			t.Fatalf("spool file still exists after release: %v", err)
		}
	})

	t.Run("real http client above buffer cap", func(t *testing.T) {
		big := `{"error":{"type":"rate_limit_error","message":"` + strings.Repeat("z", maxBuffered429Body+4096) + `"}}`
		if len(big) <= maxBuffered429Body {
			t.Fatalf("test body len = %d, want > %d", len(big), maxBuffered429Body)
		}
		large := large429Upstream(t, big)
		edge := newLegacyTestEdge(t, large.URL)
		srv := httptest.NewServer(edge)
		t.Cleanup(srv.Close)
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Session-Id", "sess-huge-429-http")
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("client request: %v", err)
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			t.Fatalf("reading 429 response: %v", readErr)
		}
		if resp.StatusCode != http.StatusTooManyRequests || string(body) != big {
			t.Fatalf("response = %d body len %d, want 429 len %d", resp.StatusCode, len(body), len(big))
		}
		if resp.ContentLength != int64(len(big)) || resp.Header.Get("Content-Length") != strconv.Itoa(len(big)) {
			t.Fatalf("Content-Length = %d/%q, want %d", resp.ContentLength, resp.Header.Get("Content-Length"), len(big))
		}
		if got := resp.Header.Get("X-Upstream-Marker"); got != "large-429" {
			t.Fatalf("upstream marker header = %q", got)
		}
	})
}

// A spool write failure while capturing a large 429 is logged with the provider
// name and keeps the response partial so Content-Length is dropped.
func TestLast429SpoolWriteFailureIsLogged(t *testing.T) {
	logs := captureLogs(t)
	pathFile, err := os.CreateTemp("", "fluffle-429-test-*.tmp")
	if err != nil {
		t.Fatal(err)
	}
	name := pathFile.Name()
	if err := pathFile.Close(); err != nil {
		t.Fatal(err)
	}
	readOnly, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = readOnly.Close()
		_ = os.Remove(name)
	})
	old := create429Spool
	create429Spool = func() (*os.File, error) { return readOnly, nil }
	t.Cleanup(func() { create429Spool = old })

	payload := bytes.Repeat([]byte("w"), maxBuffered429Body+1024)
	resp := &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Header: http.Header{
			"Content-Type":   {"application/json"},
			"Content-Length": {strconv.Itoa(len(payload))},
		},
		Body:          io.NopCloser(bytes.NewReader(payload)),
		ContentLength: int64(len(payload)),
	}
	p := &providerRuntime{cfg: config.Provider{Name: "upstream"}}
	fail := captureLast429(p, resp, func() {})
	if fail.complete {
		t.Fatal("spool write failure was not marked incomplete")
	}
	if got := fail.header.Get("Content-Length"); got != "" {
		t.Fatalf("Content-Length = %q, want dropped", got)
	}
	if !strings.Contains(logs.String(), "429 spool write failed provider=upstream") {
		t.Fatalf("logs missing spool write failure: %s", logs.String())
	}
	fail.release()
	if _, err := os.Stat(name); !os.IsNotExist(err) {
		t.Fatalf("spool file still exists after release: %v", err)
	}
}

// A last provider that advertises a Content-Length larger than the bytes it
// sends must not have the mismatched length passed through to the client.
func TestTruncated429DropsContentLength(t *testing.T) {
	const advertised = 1040
	partial := strings.Repeat("p", 50)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Errorf("response writer does not support hijacking")
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		_, _ = rw.WriteString("HTTP/1.1 429 Too Many Requests\r\n" +
			"Content-Type: application/json\r\n" +
			"Content-Length: " + strconv.Itoa(advertised) + "\r\n" +
			"X-Upstream-Marker: truncated\r\n" +
			"Connection: close\r\n\r\n" + partial)
		_ = rw.Flush()
		_ = conn.Close()
	}))
	t.Cleanup(up.Close)

	check := func(t *testing.T, status int, header http.Header, body []byte) {
		t.Helper()
		if status != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", status)
		}
		if string(body) != partial {
			t.Fatalf("body = %q (len %d), want %q", body, len(body), partial)
		}
		if got := header.Get("Content-Length"); got != "" && got != strconv.Itoa(len(partial)) {
			t.Fatalf("Content-Length = %q, want absent or %d", got, len(partial))
		}
		if got := header.Get("X-Upstream-Marker"); got != "truncated" {
			t.Fatalf("upstream marker header = %q", got)
		}
	}

	t.Run("recorder", func(t *testing.T) {
		e := newLegacyTestEdge(t, up.URL)
		rec := serveChat(e, chatRequest("sess-truncated-429", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		check(t, rec.Code, rec.Header(), rec.Body.Bytes())
	})

	t.Run("real http client", func(t *testing.T) {
		e := newLegacyTestEdge(t, up.URL)
		srv := httptest.NewServer(e)
		t.Cleanup(srv.Close)
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Session-Id", "sess-truncated-429-http")
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("client request: %v", err)
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			t.Fatalf("reading 429 response: %v", readErr)
		}
		check(t, resp.StatusCode, resp.Header, body)
		if resp.ContentLength != -1 && resp.ContentLength != int64(len(partial)) {
			t.Fatalf("client ContentLength = %d, want absent or %d", resp.ContentLength, len(partial))
		}
	})
}

// A >256 KiB 429 body whose upstream truncates mid-body must not pass the
// advertised Content-Length through; the client reads the partial body without
// an unexpected EOF.
func TestTruncatedLarge429DropsContentLength(t *testing.T) {
	const advertised = 1 << 20
	partial := bytes.Repeat([]byte("p"), maxBuffered429Body+64<<10)
	if len(partial) <= maxBuffered429Body || len(partial) >= advertised {
		t.Fatalf("test partial len = %d, want between %d and %d", len(partial), maxBuffered429Body, advertised)
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Errorf("response writer does not support hijacking")
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		_, _ = rw.WriteString("HTTP/1.1 429 Too Many Requests\r\n" +
			"Content-Type: application/json\r\n" +
			"Content-Length: " + strconv.Itoa(advertised) + "\r\n" +
			"X-Upstream-Marker: truncated-large\r\n" +
			"Connection: close\r\n\r\n")
		_, _ = rw.Write(partial)
		_ = rw.Flush()
		_ = conn.Close()
	}))
	t.Cleanup(up.Close)

	check := func(t *testing.T, status int, header http.Header, body []byte) {
		t.Helper()
		if status != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", status)
		}
		if !bytes.Equal(body, partial) {
			t.Fatalf("body len = %d, want %d", len(body), len(partial))
		}
		if got := header.Get("Content-Length"); got != "" && got != strconv.Itoa(len(partial)) {
			t.Fatalf("Content-Length = %q, want absent or %d", got, len(partial))
		}
		if got := header.Get("X-Upstream-Marker"); got != "truncated-large" {
			t.Fatalf("upstream marker header = %q", got)
		}
	}

	t.Run("recorder", func(t *testing.T) {
		e := newLegacyTestEdge(t, up.URL)
		rec := serveChat(e, chatRequest("sess-truncated-large-429", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		check(t, rec.Code, rec.Header(), rec.Body.Bytes())
	})

	t.Run("real http client", func(t *testing.T) {
		e := newLegacyTestEdge(t, up.URL)
		srv := httptest.NewServer(e)
		t.Cleanup(srv.Close)
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Session-Id", "sess-truncated-large-429-http")
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("client request: %v", err)
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			t.Fatalf("reading partial 429 response: %v", readErr)
		}
		check(t, resp.StatusCode, resp.Header, body)
		if resp.ContentLength != -1 && resp.ContentLength != int64(len(partial)) {
			t.Fatalf("client ContentLength = %d, want absent or %d", resp.ContentLength, len(partial))
		}
	})
}

// A >256 KiB burst-limiter 429 must pass through even on a legacy edge with a
// Forwarder; only a complete, in-memory spent-plan 429 triggers hub failover.
func TestLargeBurst429PassesThroughWithoutFailover(t *testing.T) {
	burst := `{"error":{"type":"rate_limit_error","message":"` + strings.Repeat("q", maxBuffered429Body+4096) + `"}}`
	if len(burst) <= maxBuffered429Body {
		t.Fatalf("test body len = %d, want > %d", len(burst), maxBuffered429Body)
	}
	t.Run("large burst limiter passes through", func(t *testing.T) {
		up := large429Upstream(t, burst)
		e := newLegacyTestEdge(t, up.URL)
		fwd := &recordingFwd{moved: true, failoverTo: "hub"}
		e.Fwd = fwd
		req := chatRequest("sess-large-burst-429", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
		rec := serveChat(e, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", rec.Code)
		}
		if rec.Body.String() != burst {
			t.Fatalf("429 body len = %d, want %d", rec.Body.Len(), len(burst))
		}
		if fwd.failover || fwd.called {
			t.Fatalf("large burst 429 triggered failover=%v forward=%v", fwd.failover, fwd.called)
		}
		if got := req.Header.Get(HeaderMoved); got != "" {
			t.Fatalf("Moved header = %q, want empty", got)
		}
	})
	t.Run("small spent plan still fails over", func(t *testing.T) {
		up := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded","message":"spent"}}`)
		e := newLegacyTestEdge(t, up.srv.URL)
		fwd := &recordingFwd{moved: true, failoverTo: "hub"}
		e.Fwd = fwd
		req := chatRequest("sess-spent-plan-429", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
		rec := serveChat(e, req)
		if rec.Code != http.StatusOK || !fwd.called || !fwd.failover || fwd.header != "1" {
			t.Fatalf("spent plan failover = status %d called %v failover %v header %q", rec.Code, fwd.called, fwd.failover, fwd.header)
		}
	})
}

func TestProviderInvalidRequest400FallsBackToNextProvider(t *testing.T) {
	p1 := newFakeUpstream(t, http.StatusBadRequest,
		`{"code":"upstream_error","message":"The request could not be completed"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})

	req := chatRequest("sess-invalid-request", `{"model":"client-model","messages":[{"role":"user","content":"hello"}]}`)
	rec := serveChat(e, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("invalid-request fallback = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("requests = open-design:%d opencode:%d; want 1/1", p1.count(), p2.count())
	}
}

// When a provider answers 429 and a later fallback fails before connecting,
// the earlier 429 is passed through instead of an egress-failure 503, both
// locally and for relayed requests.
func TestFallbackEgressFailurePassesThroughPrevious429(t *testing.T) {
	const p1Body = `{"error":{"type":"quota_exceeded","message":"spent"}}`
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	for _, relayed := range []bool{false, true} {
		name := "local"
		if relayed {
			name = "relayed"
		}
		t.Run(name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, p1Body)
			e := newMultiProviderEdge(t, p1.srv.URL, "http://"+closedAddr, multiEdgeOptions{})
			e.retryWindow = 40 * time.Millisecond
			e.retryBackoff = 5 * time.Millisecond
			req := chatRequest("sess-429-then-egress", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
			if relayed {
				req = req.WithContext(tunnel.WithRelayed(req.Context()))
			}
			rec := serveChat(e, req)
			if rec.Code != http.StatusTooManyRequests {
				t.Fatalf("status = %d, want 429 (body %q)", rec.Code, rec.Body.String())
			}
			if rec.Body.String() != p1Body {
				t.Fatalf("body = %q, want %q", rec.Body.String(), p1Body)
			}
			for _, h := range []string{HeaderNotServed, HeaderEgressFailed} {
				if got := rec.Header().Get(h); got != "" {
					t.Fatalf("429 pass-through carried egress marker %s=%q", h, got)
				}
			}
			if p1.count() != 1 {
				t.Fatalf("provider 1 requests = %d, want 1", p1.count())
			}
		})
	}
}

// Very large Retry-After or configured cooldown values saturate instead of
// overflowing time.Duration into a past deadline.
func TestRateLimitOverflowStaysCooling(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	const huge = 9999999999
	for _, tc := range []struct {
		name       string
		retryAfter string
		configured int
	}{
		{"huge Retry-After", "9999999999", 60},
		{"huge configured cooldown", "", huge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, `rate limited`)
			if tc.retryAfter != "" {
				p1.setRetryAfter(tc.retryAfter)
			}
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{
				edit: func(a, b *config.Provider) { a.CooldownSeconds = tc.configured },
			})
			e.SetNow(fixedNow(base))
			logs := captureLogs(t)

			rec := serveChat(e, chatRequest("sess-overflow-a", `{"model":"m"}`))
			if rec.Code != http.StatusOK || p1.count() != 1 || p2.count() != 1 {
				t.Fatalf("first response = %d %q, requests = p1:%d p2:%d", rec.Code, rec.Body.String(), p1.count(), p2.count())
			}
			st := statusMap(t, e)["open-design"]
			if st["cooling"] != true || st["usable"] != false || st["reason"] != "rate_limited" {
				t.Fatalf("provider 1 after huge 429 = %v", st)
			}
			until, ok := st["cooldownUntil"].(string)
			if !ok || until == "" {
				t.Fatalf("cooling provider has no cooldownUntil: %v", st)
			}
			parsed, err := time.Parse(time.RFC3339, until)
			if err != nil || !parsed.After(base) {
				t.Fatalf("cooldownUntil = %q, want after %s", until, base.Format(time.RFC3339))
			}

			// A new session must keep skipping the cooling provider.
			rec = serveChat(e, chatRequest("sess-overflow-b", `{"model":"m"}`))
			if rec.Code != http.StatusOK || p1.count() != 1 || p2.count() != 2 {
				t.Fatalf("second session response = %d %q, requests = p1:%d p2:%d", rec.Code, rec.Body.String(), p1.count(), p2.count())
			}
			if strings.Contains(logs.String(), "cooldown=-") {
				t.Fatalf("negative cooldown logged: %s", logs.String())
			}
		})
	}
}

func TestEgressFailureReasonMatchesDocumentedName(t *testing.T) {
	if reasonEgressFailed != "egress_failure" {
		t.Fatalf("reason constant = %q, want egress_failure", reasonEgressFailed)
	}
	text := providerReasonText(reasonEgressFailed)
	if !strings.Contains(text, "(egress_failure)") || strings.Contains(text, "egress_failed") {
		t.Fatalf("provider reason text = %q, want egress_failure", text)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := ln.Addr().String()
	_ = ln.Close()

	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, "http://"+closedAddr, p2.srv.URL, multiEdgeOptions{})
	e.retryWindow = 60 * time.Millisecond
	e.retryBackoff = 10 * time.Millisecond
	logs := captureLogs(t)
	rec := serveChat(e, chatRequest("sess-egress-reason", `{"model":"m"}`))
	if rec.Code != http.StatusOK || p2.count() != 1 {
		t.Fatalf("response = %d %q p2=%d", rec.Code, rec.Body.String(), p2.count())
	}
	logText := logs.String()
	if !strings.Contains(logText, "egress_failure") {
		t.Fatalf("logs missing egress_failure: %s", logText)
	}
	if strings.Contains(logText, "egress_failed") {
		t.Fatalf("logs still contain egress_failed: %s", logText)
	}
	if got := statusMap(t, e)["opencode-go"]["fallbackReason"]; got != "egress_failure" {
		t.Fatalf("fallbackReason = %v, want egress_failure", got)
	}
}

// Concurrent requests for one session exercise isColdPoint against
// selectProvider's session updates for the race detector.
func TestConcurrentSameSessionRequestsNoRace(t *testing.T) {
	p1 := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	bad := make(chan int, 16)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				req := chatRequest("sess-concurrent", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
				rec := httptest.NewRecorder()
				e.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					select {
					case bad <- rec.Code:
					default:
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	close(bad)
	for code := range bad {
		t.Errorf("concurrent request status = %d, want 200", code)
	}
}
