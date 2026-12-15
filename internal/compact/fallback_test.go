package compact

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// AC4: the Go fallback posts the documented request shape and never sends the
// MiniMax thinking field.
func TestGoFallbackRequestShape(t *testing.T) {
	logs := captureLogs(t)
	p := newChainProvider(t, "fail", 90, "http500")

	var (
		mu      sync.Mutex
		method  string
		path    string
		auth    string
		session string
		extra   string
		ctype   string
		rawBody string
		calls   atomic.Int32
	)
	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		method, path = r.Method, r.URL.Path
		auth = r.Header.Get("Authorization")
		session = r.Header.Get("X-Opencode-Session")
		extra = r.Header.Get("X-Extra")
		ctype = r.Header.Get("Content-Type")
		rawBody = string(body)
		mu.Unlock()
		calls.Add(1)
		fmt.Fprint(w, `{"choices":[{"message":{"content":"GO FALLBACK SUMMARY"}}]}`)
	}))
	defer fallbackSrv.Close()

	fb := NewFallback(fallbackSrv.URL, "/edge", "hy4-flash", "Authorization", "Bearer GO-KEY",
		"X-Opencode-Session", map[string]string{"X-Extra": "yes"}, 500_000)
	m := NewManager(Config{KeepRecent: 2}, []Provider{p.provider(0, 1_000_000)}, fb)

	in := body("SENTINEL-ORIGINAL-42", "assistant-1", "user-2", "assistant-3", "tail-1", "tail-2")
	out, err := m.Prepare(context.Background(), "conv", in, true)
	if err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if calls.Load() != 1 {
		t.Fatalf("fallback calls = %d, want 1", calls.Load())
	}
	if method != http.MethodPost || path != "/edge/v1/chat/completions" {
		t.Fatalf("request = %s %s", method, path)
	}
	if auth != "Bearer GO-KEY" {
		t.Fatalf("Authorization = %q", auth)
	}
	if extra != "yes" {
		t.Fatalf("X-Extra = %q", extra)
	}
	if !strings.HasPrefix(session, "fluffle-compact-") {
		t.Fatalf("X-Opencode-Session = %q, want an ephemeral compact session", session)
	}
	if ctype != "application/json" {
		t.Fatalf("Content-Type = %q", ctype)
	}

	var req struct {
		Model     string                     `json:"model"`
		MaxTokens int                        `json:"max_tokens"`
		Thinking  json.RawMessage            `json:"thinking"`
		Messages  []map[string]string        `json:"messages"`
		Extra     map[string]json.RawMessage `json:"-"`
	}
	if err := json.Unmarshal([]byte(rawBody), &req); err != nil {
		t.Fatal(err)
	}
	if req.Model != "hy4-flash" {
		t.Fatalf("model = %q", req.Model)
	}
	if req.MaxTokens != 6000 {
		t.Fatalf("max_tokens = %d", req.MaxTokens)
	}
	if req.Thinking != nil {
		t.Fatalf("fallback body carried thinking: %s", req.Thinking)
	}
	if len(req.Messages) != 1 || req.Messages[0]["role"] != "user" {
		t.Fatalf("messages = %+v", req.Messages)
	}
	content := req.Messages[0]["content"]
	if !strings.Contains(content, "SENTINEL-ORIGINAL-42") {
		t.Fatalf("fallback body lacks the summarized text: %s", content)
	}
	if !strings.Contains(content, "Compress the conversation above") {
		t.Fatalf("fallback body lacks the instruction: %s", content)
	}

	if !strings.Contains(string(out), "GO FALLBACK SUMMARY") {
		t.Fatalf("result lacks the fallback summary: %s", out)
	}
	st := m.Status()
	if st.LastProvider != "go:hy4-flash" || !st.Fallback || st.LastError != "" {
		t.Fatalf("status = %+v", st)
	}
	if !strings.Contains(logs.String(), "original conversation") || !strings.Contains(logs.String(), "Go account") {
		t.Fatalf("log lacks the privacy warning: %s", logs.String())
	}
	if !strings.Contains(logs.String(), "falling back to go:hy4-flash") {
		t.Fatalf("log does not name the Go fallback as the next target: %s", logs.String())
	}
	if got := p.summaryCalls.Load(); got != 1 {
		t.Fatalf("provider summaries = %d, want 1", got)
	}
}

// AC7/R7: the fallback splits with its own limit, not the last provider's.
func TestGoFallbackUsesItsOwnLimit(t *testing.T) {
	p := newChainProvider(t, "fail", 90, "http500")

	var messages []string
	for i := 0; i < 10; i++ {
		messages = append(messages, strings.Repeat(fmt.Sprintf("%02d", i), 200))
	}
	in := body(messages...)
	parsed, err := Parse(in)
	if err != nil {
		t.Fatal(err)
	}
	cut := parsed.PlanCut(2)
	text := parsed.TextFor(cut)
	const fallbackLimit = 80
	want := len(splitEven(text, fallbackLimit))
	if want < 2 {
		t.Fatalf("test text split into %d parts; want several", want)
	}

	var (
		mu       sync.Mutex
		bodies   []string
		sessions []string
	)
	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		n := len(bodies) + 1
		bodies = append(bodies, string(body))
		sessions = append(sessions, r.Header.Get("X-Opencode-Session"))
		mu.Unlock()
		fmt.Fprintf(w, `{"choices":[{"message":{"content":"GO-%d"}}]}`, n)
	}))
	defer fallbackSrv.Close()

	// The provider's own limit is large, so only the fallback's limit can
	// produce this split count.
	fb := NewFallback(fallbackSrv.URL, "", "hy4-flash", "Authorization", "Bearer go", "X-Opencode-Session", nil, fallbackLimit)
	m := NewManager(Config{KeepRecent: 2}, []Provider{p.provider(0, 1_000_000)}, fb)
	out, err := m.Prepare(context.Background(), "conv", in, true)
	if err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != want {
		t.Fatalf("fallback calls = %d, want %d", len(bodies), want)
	}
	for i, session := range sessions {
		if session == "" || session != sessions[0] {
			t.Fatalf("fallback call %d session = %q, want the same non-empty id as %q", i, session, sessions[0])
		}
	}
	for i, raw := range bodies {
		var req struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.Unmarshal([]byte(raw), &req); err != nil {
			t.Fatal(err)
		}
		prefix := fmt.Sprintf("Part %d of %d.", i+1, want)
		if !strings.HasPrefix(req.Messages[0].Content, prefix) {
			t.Fatalf("call %d content does not start %q", i+1, prefix)
		}
	}
	for i := 1; i <= want; i++ {
		if !strings.Contains(string(out), fmt.Sprintf("GO-%d", i)) {
			t.Fatalf("joined summary lacks part %d: %s", i, out)
		}
	}
}

// The hub provider's path prefix sits before the client's /v1 API path, exactly
// as the edge joins it. A deployed prefix such as /inference/go/openai must
// yield /inference/go/openai/v1/chat/completions, not .../openai/chat/completions.
func TestGoFallbackKeepsTheV1ChatPath(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		fmt.Fprint(w, `{"choices":[{"message":{"content":"GO"}}]}`)
	}))
	defer srv.Close()

	fb := NewFallback(srv.URL, "/inference/go/openai", "hy4-flash", "Authorization", "Bearer go", "", nil, 500_000)
	if _, err := fb.Summarize(context.Background(), "text"); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/inference/go/openai/v1/chat/completions" {
		t.Fatalf("fallback path = %q, want /inference/go/openai/v1/chat/completions", gotPath)
	}
}
