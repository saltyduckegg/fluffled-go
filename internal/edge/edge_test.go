package edge

import (
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/saltyduckegg/fluffled-go/internal/config"
)

const testSalt = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

type recordingFwd struct {
	moved        bool
	peer         string
	failoverTo   string
	called       bool
	failover     bool
	header       string
	affinity     string
	conversation string
}

func (f *recordingFwd) Target(affinity, conversation string, tokens int) (string, bool) {
	f.affinity = affinity
	f.conversation = conversation
	return f.peer, f.moved
}
func (f *recordingFwd) Failover(context.Context, string) string {
	f.failover = true
	return f.failoverTo
}
func (f *recordingFwd) Forward(w http.ResponseWriter, r *http.Request, body []byte, peer string) bool {
	f.called = true
	f.header = r.Header.Get(HeaderMoved)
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
	e, err := New(&config.Config{KeyID: "n", Upstream: up.URL, PathPrefix: "", SessionSalt: testSalt}, "k")
	if err != nil {
		t.Fatal(err)
	}
	e.Fwd = fwd

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "sess-1")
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
	e, err := New(&config.Config{KeyID: "n", Upstream: up.URL, PathPrefix: "", SessionSalt: testSalt}, "k")
	if err != nil {
		t.Fatal(err)
	}
	e.Fwd = fwd

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "sess-1")
	e.ServeHTTP(httptest.NewRecorder(), req)

	if !fwd.called {
		t.Fatal("a spent plan did not switch accounts")
	}
	if fwd.header != "1" {
		t.Fatalf("a spent plan did not mark the quota move: %q", fwd.header)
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
			Upstream:    "http://127.0.0.1:1",
			PathPrefix:  "/v1",
			SessionSalt: testSalt,
		}, "k")
		if err != nil {
			t.Fatal(err)
		}
		e.Fwd = fwd

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("X-Opencode-Session", "sess-1")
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
			e, err := New(&config.Config{KeyID: "n", Upstream: up.URL, PathPrefix: "", SessionSalt: testSalt}, "k")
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

func newTestEdge(t *testing.T, keyID string) *Edge {
	t.Helper()
	salt, err := hex.DecodeString("00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	return &Edge{cfg: &config.Config{KeyID: keyID}, salt: salt}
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
