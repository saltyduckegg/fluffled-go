package edge

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/session"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

const testSalt = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

func TestAccountFingerprintTracksEffectiveUpstreamRouting(t *testing.T) {
	defaults := config.Provider{
		BaseURL: "https://provider.example", PathPrefix: "/tenant-a",
		SessionHeader: "X-Session-Id", AuthHeader: "Authorization", AuthScheme: "Bearer",
		ExtraHeaders: map[string]string{"X-Tenant": "project-a", "X-Region": "east"},
	}
	fingerprint := func(p config.Provider) string {
		t.Helper()
		e, err := New(&config.Config{Provider: p, KeyID: "same-account", SessionSalt: testSalt}, "same-key")
		if err != nil {
			t.Fatal(err)
		}
		return e.AccountFingerprint()
	}
	original := fingerprint(defaults)
	equivalent := defaults
	equivalent.BaseURL += "/"
	equivalent.AuthHeader = "authorization"
	equivalent.SessionHeader = "x-session-id"
	equivalent.ExtraHeaders = map[string]string{"x-region": "east", "x-tenant": "project-a"}
	if got := fingerprint(equivalent); got != original {
		t.Fatal("equivalent header spellings and order changed the fingerprint")
	}
	for _, tc := range []struct {
		name   string
		change func(*config.Provider)
	}{
		{"tenant path", func(p *config.Provider) { p.PathPrefix = "/tenant-b" }},
		{"tenant header", func(p *config.Provider) {
			p.ExtraHeaders = map[string]string{"X-Tenant": "project-b", "X-Region": "east"}
		}},
		{"auth header", func(p *config.Provider) { p.AuthHeader = "X-Api-Key" }},
		{"auth scheme", func(p *config.Provider) { p.AuthScheme = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := defaults
			tc.change(&changed)
			if got := fingerprint(changed); got == original {
				t.Fatal("changed upstream route reused the account fingerprint")
			}
		})
	}
}

type recordingFwd struct {
	moved        bool
	blocked      bool
	peer         string
	failoverTo   string
	called       bool
	failover     bool
	header       string
	direct       string
	userAgent    string
	client       string
	affinity     string
	conversation string
	sessions     http.Header
	subagent     bool
}

func (f *recordingFwd) Target(affinity, conversation string, tokens int, subagent bool) (string, bool, bool) {
	f.affinity = affinity
	f.conversation = conversation
	f.subagent = subagent
	return f.peer, f.moved, f.blocked
}
func (f *recordingFwd) Failover(context.Context, string, string, bool) string {
	f.failover = true
	return f.failoverTo
}
func (f *recordingFwd) Forward(w http.ResponseWriter, r *http.Request, body []byte, peer string) bool {
	f.called = true
	f.header = r.Header.Get(HeaderMoved)
	f.direct = r.Header.Get(HeaderDirectSwitch)
	f.userAgent = r.Header.Get("User-Agent")
	f.client = r.Header.Get("X-Opencode-Client")
	f.sessions = r.Header.Clone()
	w.WriteHeader(http.StatusOK)
	return true
}

func TestBurstLimitIsPassedThrough(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"type":"rate_limit_error","message":"Rate limit exceeded. Please try again later."}}`))
	}))
	defer up.Close()

	fwd := &recordingFwd{moved: true, failoverTo: "hub"}
	e, err := New(&config.Config{KeyID: "n", Provider: config.Provider{BaseURL: up.URL, SessionHeader: "X-Session-Id"}, SessionSalt: testSalt}, "k")
	if err != nil {
		t.Fatal(err)
	}
	e.Fwd = fwd

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Session-Id", "sess-1")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want 429", rec.Code)
	}
	if fwd.called {
		t.Fatal("a burst limit switched accounts")
	}
	if !strings.Contains(rec.Body.String(), "rate_limit_error") {
		t.Fatalf("body %q", rec.Body.String())
	}
}

func TestSpentPlanFailsOver(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"type":"quota_exceeded","message":"This account has no allowance left."}}`))
	}))
	defer up.Close()

	fwd := &recordingFwd{moved: true, failoverTo: "hub"}
	e, err := New(&config.Config{KeyID: "n", Provider: config.Provider{BaseURL: up.URL, SessionHeader: "X-Session-Id"}, SessionSalt: testSalt}, "k")
	if err != nil {
		t.Fatal(err)
	}
	e.Fwd = fwd

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Session-Id", "sess-1")
	e.ServeHTTP(httptest.NewRecorder(), req)

	if !fwd.called {
		t.Fatal("a spent plan did not switch accounts")
	}
	if fwd.header != "1" {
		t.Fatalf("a spent plan did not mark the quota move: %q", fwd.header)
	}
	if fwd.direct != "1" {
		t.Fatalf("a spent plan did not mark the direct rate-limit switch: %q", fwd.direct)
	}
}

func TestSessionlessRequestStaysOnEntryAccount(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"successful inference", http.StatusOK, `{"model":"fixture"}`},
		{"spent allowance", http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.Header.Get("Authorization"); got != "Bearer local-key" {
					t.Errorf("upstream authorization = %q, want the local credential", got)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer up.Close()

			e, err := New(&config.Config{
				KeyID: "entry", SessionSalt: testSalt,
				Provider: config.Provider{
					BaseURL: up.URL, SessionHeader: "X-Session-Id",
					AuthHeader: "Authorization", AuthScheme: "Bearer",
				},
			}, "local-key")
			if err != nil {
				t.Fatal(err)
			}
			fwd := &recordingFwd{peer: "hub", failoverTo: "other-hub"}
			e.Fwd = fwd
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"fixture"}`))
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			if rec.Code != tc.status || rec.Body.String() != tc.body {
				t.Fatalf("anonymous response = %d %q, want %d %q", rec.Code, rec.Body.String(), tc.status, tc.body)
			}
			if fwd.called || fwd.failover {
				t.Fatalf("anonymous request left its entry account: forward=%v failover=%v", fwd.called, fwd.failover)
			}
		})
	}
}

// The serving node marks a relayed response with its own id, and the request
// marker that asked for it never reaches the upstream.
func TestServedByHeaderIsSetAndTheMarkerIsStripped(t *testing.T) {
	var sawWant string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawWant = r.Header.Get(HeaderWantServedBy)
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	e, err := New(&config.Config{
		ID:    "node-c",
		KeyID: "node-c",
		Provider: config.Provider{
			BaseURL:       up.URL,
			SessionHeader: "X-Opencode-Session",
		},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req = req.WithContext(tunnel.WithRelayed(req.Context()))
	req.Header.Set(HeaderWantServedBy, "1")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if got := rec.Header().Get(HeaderServedBy); got != "node-c" {
		t.Fatalf("served-by = %q; want node-c", got)
	}
	if sawWant != "" {
		t.Fatalf("upstream saw the internal marker %q", sawWant)
	}
}

// A client cannot forge the routing markers: they are stripped before the
// request is forwarded upstream.
func TestForgedInternalHeadersAreStripped(t *testing.T) {
	var got http.Header
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	e, err := New(&config.Config{
		ID:    "node-c",
		KeyID: "node-c",
		Provider: config.Provider{
			BaseURL:       up.URL,
			SessionHeader: "X-Opencode-Session",
		},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	for _, h := range []string{HeaderOwner, HeaderEpoch, HeaderHome, HeaderHop, HeaderFrom, HeaderServedBy} {
		req.Header.Set(h, "forged")
	}
	e.ServeHTTP(httptest.NewRecorder(), req)

	for _, h := range []string{HeaderOwner, HeaderEpoch, HeaderHome, HeaderHop, HeaderFrom, HeaderServedBy} {
		if v := got.Get(h); v != "" {
			t.Fatalf("upstream saw forged %s = %q", h, v)
		}
	}
}

func TestBlockedTargetReturns503(t *testing.T) {
	fwd := &recordingFwd{blocked: true}
	e, err := New(&config.Config{
		ID:          "n",
		KeyID:       "n",
		Provider:    config.Provider{BaseURL: "http://127.0.0.1:1", SessionHeader: "X-Session-Id"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	e.Fwd = fwd

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Session-Id", "s1")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 when the session is blocked", rec.Code)
	}
	if fwd.called {
		t.Fatal("a blocked session was forwarded")
	}
}

// A client-supplied legacy relay marker must not bypass routing; forged
// internal headers are stripped on the local path.
func TestClientLegacyForwardedDoesNotBypassRouting(t *testing.T) {
	fwd := &recordingFwd{peer: "hub"}
	e, err := New(&config.Config{
		ID:          "n",
		KeyID:       "n",
		Provider:    config.Provider{BaseURL: "http://127.0.0.1:1", SessionHeader: "X-Session-Id"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	e.Fwd = fwd

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Session-Id", "s1")
	req.Header.Set(LegacyHeaderForwarded, "1")
	req.Header.Set(HeaderOwner, "forged")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if !fwd.called {
		t.Fatal("a client-sent X-Trinity-Forwarded bypassed the router")
	}
	if fwd.affinity != "s1" {
		t.Fatalf("router affinity = %q; want s1", fwd.affinity)
	}
}

// A client-supplied Want-Served-By is not honoured on the local edge.
func TestClientWantServedByIsStripped(t *testing.T) {
	var sawWant string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawWant = r.Header.Get(HeaderWantServedBy)
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	e, err := New(&config.Config{
		ID:          "node-c",
		KeyID:       "node-c",
		Provider:    config.Provider{BaseURL: up.URL, SessionHeader: "X-Opencode-Session"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set(HeaderWantServedBy, "1")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if got := rec.Header().Get(HeaderServedBy); got != "" {
		t.Fatalf("local response carried Served-By=%q", got)
	}
	if sawWant != "" {
		t.Fatalf("upstream saw the internal marker %q", sawWant)
	}
}

// An upstream response cannot spoof internal routing markers; the edge strips
// them and sets its own Served-By when asked.
func TestUpstreamCannotSpoofInternalResponseHeaders(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderNotServed, "1")
		w.Header().Set(HeaderPoolFull, "1")
		w.Header().Set(HeaderServedBy, "evil")
		w.Header().Set("X-Trinity-Moved", "1")
		w.WriteHeader(http.StatusConflict)
	}))
	defer up.Close()
	e, err := New(&config.Config{
		ID:          "node-c",
		KeyID:       "node-c",
		Provider:    config.Provider{BaseURL: up.URL, SessionHeader: "X-Opencode-Session"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req = req.WithContext(tunnel.WithRelayed(req.Context()))
	req.Header.Set(HeaderWantServedBy, "1")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d; want 409", rec.Code)
	}
	for _, h := range []string{HeaderNotServed, HeaderPoolFull, "X-Trinity-Moved"} {
		if got := rec.Header().Get(h); got != "" {
			t.Fatalf("client saw spoofed internal header %s=%q", h, got)
		}
	}
	if got := rec.Header().Get(HeaderServedBy); got != "node-c" {
		t.Fatalf("served-by = %q; want the edge's own id", got)
	}
	for k := range rec.Header() {
		lk := strings.ToLower(k)
		if strings.HasPrefix(lk, "x-fluffle-") && lk != strings.ToLower(HeaderServedBy) {
			t.Fatalf("client saw internal response header %s", k)
		}
		if strings.HasPrefix(lk, "x-trinity-") {
			t.Fatalf("client saw legacy internal response header %s", k)
		}
	}
}

func TestShortTermLimitClassification(t *testing.T) {
	cases := []struct {
		name string
		body string
		want bool
	}{
		{"burst type", `{"error":{"type":"rate_limit_error","message":"Rate limit exceeded. Please try again later."}}`, true},
		{"burst message", `{"error":{"message":"Rate limit exceeded."}}`, true},
		{"quota", `{"error":{"type":"quota_exceeded","message":"No allowance left."}}`, false},
		{"empty", ``, false},
	}
	for _, c := range cases {
		if got := shortTermLimit([]byte(c.body)); got != c.want {
			t.Fatalf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

func TestMoveIsMarkedForTheHub(t *testing.T) {
	for _, moved := range []bool{false, true} {
		fwd := &recordingFwd{moved: moved, peer: "hub"}
		e, err := New(&config.Config{
			KeyID:       "node-1",
			Provider:    config.Provider{BaseURL: "http://127.0.0.1:1", PathPrefix: "/v1", SessionHeader: "X-Session-Id"},
			SessionSalt: testSalt,
		}, "k")
		if err != nil {
			t.Fatal(err)
		}
		e.Fwd = fwd

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("X-Session-Id", "sess-1")
		e.ServeHTTP(httptest.NewRecorder(), req)

		if !fwd.called {
			t.Fatalf("moved=%v: request was not forwarded", moved)
		}
		want := ""
		if moved {
			want = "1"
		}
		if fwd.header != want {
			t.Fatalf("moved=%v: header %q, want %q", moved, fwd.header, want)
		}
	}
}

func TestRouterSeesTheConversationNotTheAffinity(t *testing.T) {
	cases := []struct {
		name      string
		sessionID string
		wantConv  string
	}{
		{"true session id", "ses_child", "ses_child"},
		{"fallback to affinity", "", "affinity-1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))
			defer up.Close()

			fwd := &recordingFwd{}
			e, err := New(&config.Config{
				KeyID: "n",
				Provider: config.Provider{
					BaseURL:       up.URL,
					SessionHeader: "X-Opencode-Session",
					AuthHeader:    "Authorization",
					AuthScheme:    "Bearer",
				},
				SessionSalt: testSalt,
			}, "k")
			if err != nil {
				t.Fatal(err)
			}
			e.Fwd = fwd

			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
			req.Header.Set("X-Opencode-Session", "affinity-1")
			if c.sessionID != "" {
				req.Header.Set("X-Opencode-Session-Id", c.sessionID)
			}
			e.ServeHTTP(httptest.NewRecorder(), req)

			if fwd.affinity != "affinity-1" {
				t.Fatalf("affinity = %q", fwd.affinity)
			}
			if fwd.conversation != c.wantConv {
				t.Fatalf("conversation = %q, want %q", fwd.conversation, c.wantConv)
			}
		})
	}
}

func TestProviderHeadersAndPrefix(t *testing.T) {
	var got http.Header
	var path string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		path = r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	e, err := New(&config.Config{
		KeyID: "n",
		Provider: config.Provider{
			BaseURL:       up.URL,
			PathPrefix:    "/v1",
			SessionHeader: "X-Session-Id",
			AuthHeader:    "X-API-Key",
			AuthScheme:    "",
			ExtraHeaders:  map[string]string{"X-Extra": "1"},
			UsageKey:      "provider",
		},
		SessionSalt: testSalt,
	}, "secret")
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer placeholder")
	req.Header.Set("X-Session-Id", "sess-1")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if path != "/v1/chat/completions" {
		t.Fatalf("path = %q", path)
	}
	if got.Get("X-API-Key") != "secret" {
		t.Fatalf("api key = %q", got.Get("X-API-Key"))
	}
	if got.Get("Authorization") != "" {
		t.Fatalf("placeholder authorization leaked: %q", got.Get("Authorization"))
	}
	if got.Get("X-Extra") != "1" {
		t.Fatalf("extra header = %q", got.Get("X-Extra"))
	}
	if got.Get("X-Session-Id") != "sess-1" {
		t.Fatalf("session header = %q", got.Get("X-Session-Id"))
	}
}

func newTestEdge(t *testing.T, keyID string) *Edge {
	t.Helper()
	salt, err := hex.DecodeString("00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	return &Edge{cfg: &config.Config{KeyID: keyID, Provider: config.Provider{SessionHeader: "X-Session-Id"}}, salt: salt}
}

func newIdentityEdge(t *testing.T, upstream string) *Edge {
	t.Helper()
	e, err := New(&config.Config{
		Provider: config.Provider{
			BaseURL:       upstream,
			SessionHeader: "X-Opencode-Session",
			AuthHeader:    "Authorization",
			AuthScheme:    "Bearer",
		},
		KeyID:       "node-1",
		SessionSalt: testSalt,
		ClientIdentity: config.ClientIdentity{
			Mode:    "fixed",
			Version: "2.4.5",
			Build:   "latest",
		},
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestUpstreamUsesNodeIdentity(t *testing.T) {
	var got http.Header
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	e := newIdentityEdge(t, up.URL)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("User-Agent", "opencode/evil/9.9.9/desktop")
	req.Header.Set("X-Opencode-Client", "desktop")
	req.Header.Set("X-Opencode-Session", "client-session")
	req.Header.Set("X-Opencode-Session-Id", "session-id")
	req.Header.Set("X-Opencode-Parent-Session-Id", "parent-session-id")
	req.Header.Set("X-Parent-Session-Id", "parent-affinity")
	req.Header.Set("X-Session-Affinity", "affinity")
	req.Header.Set("X-Session-Id", "affinity-id")
	req.Header.Set("X-Opencode-Project", "client-project")
	e.ServeHTTP(httptest.NewRecorder(), req)

	if got == nil {
		t.Fatal("upstream was not called")
	}
	if ua := got.Values("User-Agent"); len(ua) != 1 || ua[0] != "opencode/latest/2.4.5/cli" {
		t.Fatalf("User-Agent = %#v", ua)
	}
	if got.Get("X-Opencode-Client") != "cli" {
		t.Fatalf("X-Opencode-Client = %q", got.Get("X-Opencode-Client"))
	}
	if got.Get("X-Opencode-Session") != "client-session" ||
		got.Get("X-Opencode-Session-Id") != "session-id" ||
		got.Get("X-Opencode-Parent-Session-Id") != "parent-session-id" ||
		got.Get("X-Parent-Session-Id") != "parent-affinity" ||
		got.Get("X-Session-Affinity") != "affinity" ||
		got.Get("X-Session-Id") != "affinity-id" {
		t.Fatalf("session headers changed: %#v", got)
	}
	if got.Get("X-Opencode-Project") != "client-project" {
		t.Fatalf("project header changed: %q", got.Get("X-Opencode-Project"))
	}
	if strings.Contains(got.Get("User-Agent")+got.Get("X-Opencode-Client"), "9.9.9") {
		t.Fatal("original identity survived")
	}
}

func TestMissingAndMultiValuedUserAgentAreOverwritten(t *testing.T) {
	cases := []struct {
		name string
		set  func(http.Header)
	}{
		{"missing", func(h http.Header) { h.Del("User-Agent") }},
		{"empty", func(h http.Header) { h["User-Agent"] = []string{""} }},
		{"multiple", func(h http.Header) { h["User-Agent"] = []string{"a/1", "b/2"} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got http.Header
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = r.Header.Clone()
				w.WriteHeader(http.StatusOK)
			}))
			defer up.Close()

			e := newIdentityEdge(t, up.URL)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
			tc.set(req.Header)
			e.ServeHTTP(httptest.NewRecorder(), req)

			ua := got.Values("User-Agent")
			if len(ua) != 1 || ua[0] != "opencode/latest/2.4.5/cli" {
				t.Fatalf("User-Agent = %#v", ua)
			}
		})
	}
}

func TestOffModeCopiesIdentity(t *testing.T) {
	var got http.Header
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	e, err := New(&config.Config{
		Provider: config.Provider{
			BaseURL:       up.URL,
			SessionHeader: "X-Opencode-Session",
		},
		KeyID:          "node-1",
		SessionSalt:    testSalt,
		ClientIdentity: config.ClientIdentity{Mode: "off"},
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("User-Agent", "opencode/evil/9.9.9/desktop")
	req.Header.Set("X-Opencode-Client", "desktop")
	e.ServeHTTP(httptest.NewRecorder(), req)

	if got.Get("User-Agent") != "opencode/evil/9.9.9/desktop" {
		t.Fatalf("User-Agent = %q", got.Get("User-Agent"))
	}
	if got.Get("X-Opencode-Client") != "desktop" {
		t.Fatalf("X-Opencode-Client = %q", got.Get("X-Opencode-Client"))
	}
}

func TestForwardReceivesMaskedIdentity(t *testing.T) {
	e := newIdentityEdge(t, "http://127.0.0.1:1")
	fwd := &recordingFwd{peer: "hub"}
	e.Fwd = fwd

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session-Id", "forwarded-conversation")
	req.Header.Set("User-Agent", "opencode/evil/9.9.9/desktop")
	req.Header.Set("X-Opencode-Client", "desktop")
	e.ServeHTTP(httptest.NewRecorder(), req)

	if !fwd.called {
		t.Fatal("request was not forwarded")
	}
	if fwd.userAgent != "opencode/latest/2.4.5/cli" || fwd.client != "cli" {
		t.Fatalf("forwarded identity = %q / %q", fwd.userAgent, fwd.client)
	}
}

func TestUpstreamErrorDoesNotLeakIdentity(t *testing.T) {
	var logs bytes.Buffer
	old := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(old)

	e := newIdentityEdge(t, "http://127.0.0.1:1")
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("User-Agent", "opencode/evil/9.9.9/desktop")
	req.Header.Set("X-Opencode-Client", "desktop")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if strings.Contains(rec.Body.String(), "9.9.9") || strings.Contains(rec.Body.String(), "desktop") {
		t.Fatalf("error body leaked identity: %q", rec.Body.String())
	}
	if strings.Contains(logs.String(), "9.9.9") || strings.Contains(logs.String(), "desktop") {
		t.Fatalf("log leaked identity: %q", logs.String())
	}
}

func TestLocalSessionIsUnchanged(t *testing.T) {
	e := newTestEdge(t, "node-1")
	if got := e.upstreamSession("sess-abc", false); got != "sess-abc" {
		t.Fatalf("local session changed: %q", got)
	}
}

var derivedIDShape = regexp.MustCompile(`^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$`)

func TestRelayedSessionIsDerived(t *testing.T) {
	e := newTestEdge(t, "node-1")
	got := e.upstreamSession("sess-abc", true)
	if got == "sess-abc" {
		t.Fatal("relayed session was not re-identified")
	}
	if !derivedIDShape.MatchString(got) || len(got) != 30 {
		t.Fatalf("derived id is not OpenCode-shaped: %q", got)
	}
	if again := e.upstreamSession("sess-abc", true); again != got {
		t.Fatalf("not stable: %q != %q", again, got)
	}
}

func TestRelayedSessionDependsOnKey(t *testing.T) {
	a := newTestEdge(t, "node-1").upstreamSession("sess-abc", true)
	b := newTestEdge(t, "node-2").upstreamSession("sess-abc", true)
	if a == b {
		t.Fatal("two keys derive the same id")
	}
}

func TestEmptySessionStaysEmpty(t *testing.T) {
	e := newTestEdge(t, "node-1")
	if got := e.upstreamSession("", true); got != "" {
		t.Fatalf("empty session became %q", got)
	}
}

// The six headers a real client sends must all be derived on a relayed request.
// Derivation is deterministic, so equal ids stay equal and parent ids map to the
// same derived parent.
func TestRelayedEgressDerivesEverySessionHeader(t *testing.T) {
	var got http.Header
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	e, err := New(&config.Config{
		KeyID:       "node-1",
		Provider:    config.Provider{BaseURL: up.URL, SessionHeader: "X-Opencode-Session"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}

	originals := map[string]string{
		"X-Opencode-Session":           "affinity",
		"X-Opencode-Session-Id":        "session",
		"X-Session-Affinity":           "affinity",
		"X-Session-Id":                 "affinity",
		"X-Opencode-Parent-Session-Id": "parent",
		"X-Parent-Session-Id":          "parent",
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req = req.WithContext(tunnel.WithRelayed(req.Context()))
	for h, v := range originals {
		req.Header.Set(h, v)
	}
	e.ServeHTTP(httptest.NewRecorder(), req)

	if got == nil {
		t.Fatal("upstream was not called")
	}
	salt, _ := hex.DecodeString(testSalt)
	for h, original := range originals {
		want := session.Derive(salt, original, "node-1")
		if got.Get(h) != want {
			t.Fatalf("%s = %q, want %q", h, got.Get(h), want)
		}
		if got.Get(h) == original {
			t.Fatalf("%s kept the original id %q", h, original)
		}
	}
	if got.Get("X-Opencode-Session") != got.Get("X-Session-Affinity") {
		t.Fatal("equal affinity headers did not stay equal")
	}
	if got.Get("X-Opencode-Session-Id") != session.Derive(salt, "session", "node-1") {
		t.Fatalf("session id = %q", got.Get("X-Opencode-Session-Id"))
	}
	if got.Get("X-Opencode-Parent-Session-Id") != got.Get("X-Parent-Session-Id") {
		t.Fatal("equal parent headers did not stay equal")
	}
	if got.Get("X-Opencode-Parent-Session-Id") != session.Derive(salt, "parent", "node-1") {
		t.Fatalf("parent id = %q", got.Get("X-Opencode-Parent-Session-Id"))
	}
}

// A local session keeps the ids its client sent even when the request is
// forwarded to its hub: derivation happens only at the final egress.
func TestForwardKeepsOriginalSessionHeaders(t *testing.T) {
	e := newIdentityEdge(t, "http://127.0.0.1:1")
	fwd := &recordingFwd{peer: "hub"}
	e.Fwd = fwd

	originals := map[string]string{
		"X-Opencode-Session":           "affinity",
		"X-Opencode-Session-Id":        "session",
		"X-Session-Affinity":           "affinity",
		"X-Session-Id":                 "affinity",
		"X-Opencode-Parent-Session-Id": "parent",
		"X-Parent-Session-Id":          "parent",
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	for h, v := range originals {
		req.Header.Set(h, v)
	}
	e.ServeHTTP(httptest.NewRecorder(), req)

	if !fwd.called {
		t.Fatal("request was not forwarded")
	}
	for h, want := range originals {
		if got := fwd.sessions.Get(h); got != want {
			t.Fatalf("forwarded %s = %q, want the client's %q", h, got, want)
		}
	}
}

func TestShouldGzip(t *testing.T) {
	jsonHeader := http.Header{"Content-Type": []string{"application/json"}}
	cases := []struct {
		name     string
		encoding string
		method   string
		base     string
		header   http.Header
		body     []byte
		want     bool
	}{
		{"opencode host", "", http.MethodPost, "https://opencode.ai", jsonHeader, []byte(`{"model":"m"}`), true},
		{"opencode subdomain", "", http.MethodPost, "https://api.opencode.ai", jsonHeader, []byte(`{"model":"m"}`), true},
		{"plain http host", "", http.MethodPost, "http://opencode.ai", jsonHeader, []byte(`{"model":"m"}`), false},
		{"other host", "", http.MethodPost, "https://example.com", jsonHeader, []byte(`{"model":"m"}`), false},
		{"other subdomain", "", http.MethodPost, "https://notopencode.ai", jsonHeader, []byte(`{"model":"m"}`), false},
		{"non-json", "", http.MethodPost, "https://opencode.ai", http.Header{"Content-Type": []string{"text/plain"}}, []byte("hi"), false},
		{"empty body", "", http.MethodPost, "https://opencode.ai", jsonHeader, nil, false},
		{"get", "", http.MethodGet, "https://opencode.ai", jsonHeader, []byte(`{"model":"m"}`), false},
		{"already encoded", "", http.MethodPost, "https://opencode.ai", http.Header{"Content-Type": []string{"application/json"}, "Content-Encoding": []string{"gzip"}}, []byte("x"), false},
		{"forced gzip", "gzip", http.MethodPost, "https://example.com", http.Header{"Content-Type": []string{"text/plain"}}, []byte("x"), true},
		{"forced gzip without type", "gzip", http.MethodGet, "http://127.0.0.1:1", http.Header{}, []byte("x"), true},
		{"disabled", "none", http.MethodPost, "https://opencode.ai", jsonHeader, []byte(`{"model":"m"}`), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := &Edge{cfg: &config.Config{Provider: config.Provider{BaseURL: c.base, RequestEncoding: c.encoding}}}
			if got := e.shouldGzip(c.method, c.header, c.body); got != c.want {
				t.Fatalf("shouldGzip = %v, want %v", got, c.want)
			}
		})
	}
}

func TestOutboundGzipRoundTrip(t *testing.T) {
	const original = `{"model":"m"}`
	var gotBody []byte
	var gotLength int64
	var gotEncoding string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		gotLength = r.ContentLength
		gotEncoding = r.Header.Get("Content-Encoding")
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	e, err := New(&config.Config{
		KeyID: "n",
		Provider: config.Provider{
			BaseURL:         up.URL,
			SessionHeader:   "X-Session-Id",
			RequestEncoding: "gzip",
		},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(original))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if gotEncoding != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", gotEncoding)
	}
	if int(gotLength) != len(gotBody) {
		t.Fatalf("Content-Length = %d, body is %d bytes", gotLength, len(gotBody))
	}
	if plain := gunzip(t, gotBody); plain != original {
		t.Fatalf("body = %q, want %q", plain, original)
	}
	// The real client has no minimum size, so a tiny JSON body is compressed.
	if len(gotBody) < 2 || gotBody[0] != 0x1f || gotBody[1] != 0x8b {
		t.Fatalf("body is not gzip: %x", gotBody)
	}
}

// An inbound gzipped body is decoded once; the final egress compresses it only
// when the target wants gzip, never twice.
func TestInboundGzipIsDecodedOnce(t *testing.T) {
	const original = `{"model":"m","messages":[]}`
	cases := []struct {
		name     string
		encoding string
		wantGzip bool
	}{
		{"plain target", "none", false},
		{"auto non-opencode target", "", false},
		{"gzip target", "gzip", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var gotBody []byte
			var gotLength int64
			var gotEncoding string
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotBody, _ = io.ReadAll(r.Body)
				gotLength = r.ContentLength
				gotEncoding = r.Header.Get("Content-Encoding")
				w.WriteHeader(http.StatusOK)
			}))
			defer up.Close()

			e, err := New(&config.Config{
				KeyID: "n",
				Provider: config.Provider{
					BaseURL:         up.URL,
					SessionHeader:   "X-Session-Id",
					RequestEncoding: c.encoding,
				},
				SessionSalt: testSalt,
			}, "k")
			if err != nil {
				t.Fatal(err)
			}

			compressed := gzipBytes(t, original)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(compressed))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", "gzip")
			req.Header.Set("X-Session-Id", "sess-1")
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status %d", rec.Code)
			}
			if int(gotLength) != len(gotBody) {
				t.Fatalf("Content-Length = %d, body is %d bytes", gotLength, len(gotBody))
			}
			if c.wantGzip {
				if gotEncoding != "gzip" {
					t.Fatalf("Content-Encoding = %q, want gzip", gotEncoding)
				}
				if plain := gunzip(t, gotBody); plain != original {
					t.Fatalf("body gunzipped to %q, want %q", plain, original)
				}
				return
			}
			if gotEncoding != "" {
				t.Fatalf("Content-Encoding = %q, want none", gotEncoding)
			}
			if string(gotBody) != original {
				t.Fatalf("body = %q, want plain %q", gotBody, original)
			}
		})
	}
}

func TestGzipBodyLevelSwitch(t *testing.T) {
	if gzipLevelSwitch != 2*1024*1024 {
		t.Fatalf("gzipLevelSwitch = %d, want 2 MiB", gzipLevelSwitch)
	}
	small := bytes.Repeat([]byte("a"), gzipLevelSwitch)
	large := bytes.Repeat([]byte("a"), gzipLevelSwitch+1)

	gotSmall, err := gzipBody(small)
	if err != nil {
		t.Fatal(err)
	}
	gotLarge, err := gzipBody(large)
	if err != nil {
		t.Fatal(err)
	}
	if want := gzipAt(t, small, gzip.DefaultCompression); !bytes.Equal(gotSmall, want) {
		t.Fatalf("2 MiB body was not gzipped at the default level")
	}
	if want := gzipAt(t, large, gzip.BestSpeed); !bytes.Equal(gotLarge, want) {
		t.Fatalf("2 MiB + 1 body was not gzipped at level 1")
	}
	if want := gzipAt(t, large, gzip.DefaultCompression); bytes.Equal(gotLarge, want) {
		t.Fatal("2 MiB + 1 body used the default level, not level 1")
	}
}

func gzipBytes(t *testing.T, s string) []byte {
	t.Helper()
	b, err := gzipAtBytes([]byte(s), gzip.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func gzipAt(t *testing.T, body []byte, level int) []byte {
	t.Helper()
	b, err := gzipAtBytes(body, level)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func gzipAtBytes(body []byte, level int) ([]byte, error) {
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, level)
	if err != nil {
		return nil, err
	}
	if _, err := zw.Write(body); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func gunzip(t *testing.T, body []byte) string {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	defer zr.Close()
	plain, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("gunzip: %v", err)
	}
	return string(plain)
}

// A forged client marker is stripped before routing, and the direct-switch
// marker always travels with the legacy move marker so an older hub still
// summarizes. Neither marker reaches an upstream or a client response.
func TestDirectSwitchMarkersAreInternalAndUnforgeable(t *testing.T) {
	up := newFakeUpstream(t, http.StatusOK, `{"ok":true}`)
	e := newLegacyTestEdge(t, up.srv.URL)
	fwd := &recordingFwd{peer: "hub", moved: false}
	e.Fwd = fwd
	req := chatRequest("sess-forged", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	req.Header.Set(HeaderMoved, "1")
	req.Header.Set(HeaderDirectSwitch, "1")
	req.Header.Set(LegacyHeaderMoved, "1")
	serveChat(e, req)
	if !fwd.called {
		t.Fatal("the forged marker prevented forwarding to the peer")
	}
	for name := range fwd.sessions {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-fluffle-") || strings.HasPrefix(lower, "x-trinity-") {
			t.Fatalf("forged internal header %q reached the router", name)
		}
	}
	if fwd.header != "" || fwd.direct != "" {
		t.Fatalf("forged markers survived: moved=%q direct=%q", fwd.header, fwd.direct)
	}

	h := http.Header{}
	SetDirectSwitch(h)
	if !Moved(h) || !DirectSwitch(h) {
		t.Fatalf("SetDirectSwitch did not set both markers: %v", h)
	}
	stripInternal(h)
	if len(h) != 0 {
		t.Fatalf("internal markers survived stripping: %v", h)
	}

	// The outbound upstream request carries neither marker, and the client
	// response does not either.
	fwd.peer = ""
	rec := serveChat(e, chatRequest("sess-clean", `{"model":"m"}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("clean request = %d", rec.Code)
	}
	reqs := up.requests()
	if len(reqs) != 1 {
		t.Fatalf("upstream requests = %d", len(reqs))
	}
	for name := range reqs[0].header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-fluffle-") || strings.HasPrefix(lower, "x-trinity-") {
			t.Fatalf("internal header %q reached the upstream", name)
		}
	}
	for name := range rec.Header() {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-fluffle-") || strings.HasPrefix(lower, "x-trinity-") {
			t.Fatalf("internal header %q reached the client", name)
		}
	}
}
