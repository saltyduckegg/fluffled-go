package edge

import (
	"bytes"
	"context"
	"encoding/hex"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

const testSalt = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

type recordingFwd struct {
	moved        bool
	blocked      bool
	peer         string
	failoverTo   string
	called       bool
	failover     bool
	header       string
	userAgent    string
	client       string
	affinity     string
	conversation string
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
	f.userAgent = r.Header.Get("User-Agent")
	f.client = r.Header.Get("X-Opencode-Client")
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

func TestRelayedSessionIsDerived(t *testing.T) {
	e := newTestEdge(t, "node-1")
	got := e.upstreamSession("sess-abc", true)
	if got == "sess-abc" {
		t.Fatal("relayed session was not re-identified")
	}
	if len(got) != 36 {
		t.Fatalf("derived id is not a uuid: %q", got)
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
