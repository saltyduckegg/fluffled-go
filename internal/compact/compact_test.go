package compact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func body(msgs ...string) []byte {
	var out []map[string]any
	for i, s := range msgs {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		out = append(out, map[string]any{"role": role, "content": s})
	}
	b, _ := json.Marshal(map[string]any{"model": "m", "messages": out, "tools": []any{}})
	return b
}

func TestRewriteKeepsSystemAndTail(t *testing.T) {
	b, _ := json.Marshal(map[string]any{
		"model": "m",
		"messages": []map[string]any{
			{"role": "system", "content": "you are a bot"},
			{"role": "user", "content": "one"},
			{"role": "assistant", "content": "two"},
			{"role": "user", "content": "three"},
			{"role": "assistant", "content": "four"},
		},
	})
	p, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	cut := p.PlanCut(2)
	if cut != 3 {
		t.Fatalf("cut = %d, want 3", cut)
	}
	out, err := p.Rewrite("SUMMARY", cut)
	if err != nil {
		t.Fatal(err)
	}

	var got struct {
		Model    string `json:"model"`
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	if got.Model != "m" {
		t.Fatalf("model field lost: %q", got.Model)
	}
	if len(got.Messages) != 4 {
		t.Fatalf("got %d messages, want system + summary + 2", len(got.Messages))
	}
	if got.Messages[0].Role != "system" {
		t.Fatalf("first is %q", got.Messages[0].Role)
	}
	if !strings.Contains(got.Messages[1].Content, "SUMMARY") {
		t.Fatalf("summary missing: %q", got.Messages[1].Content)
	}
	if got.Messages[3].Content != "four" {
		t.Fatalf("tail lost: %+v", got.Messages)
	}
}

func TestCutNeverStartsOnToolResult(t *testing.T) {
	var msgs []map[string]any
	msgs = append(msgs, map[string]any{"role": "system", "content": "s"})
	for i := 0; i < 6; i++ {
		msgs = append(msgs, map[string]any{"role": "user", "content": fmt.Sprintf("u%d", i)})
		msgs = append(msgs, map[string]any{"role": "assistant", "content": "", "tool_calls": []any{
			map[string]any{"id": fmt.Sprintf("c%d", i), "type": "function"},
		}})
		msgs = append(msgs, map[string]any{"role": "tool", "tool_call_id": fmt.Sprintf("c%d", i), "content": "r"})
	}
	b, _ := json.Marshal(map[string]any{"model": "m", "messages": msgs})
	p, _ := Parse(b)

	for _, keep := range []int{1, 2, 3, 4, 5} {
		cut := p.PlanCut(keep)
		if cut > 0 && roleOf(p.Messages[cut]) == "tool" {
			t.Fatalf("keep=%d cut=%d lands on a tool result", keep, cut)
		}
	}
}

func TestQuotaParsing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token_plan/remains" {
			t.Errorf("path %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer k" {
			t.Errorf("auth %q", r.Header.Get("Authorization"))
		}
		fmt.Fprint(w, `{"model_remains":[{"model_name":"video","current_interval_remaining_percent":100},{"model_name":"general","current_interval_remaining_percent":42,"current_weekly_remaining_percent":100}]}`)
	}))
	defer srv.Close()

	q, err := NewClient(srv.URL, "k", "m").Quota(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if q.Percent != 42 || q.Weekly != 100 {
		t.Fatalf("quota = %+v", q)
	}
}

func TestSummarizeChoosesThinkingPerModel(t *testing.T) {
	for _, tc := range []struct{ model, want string }{
		{"MiniMax-M3.1-Flash", "adaptive"},
		{"MiniMax-M3", "disabled"},
		{"MiniMax-M3.1-Flash-Preview", "adaptive"},
	} {
		t.Run(tc.model, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Model    string `json:"model"`
					Thinking struct {
						Type string `json:"type"`
					} `json:"thinking"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode: %v", err)
					return
				}
				if body.Model != tc.model {
					t.Errorf("model = %q, want %q", body.Model, tc.model)
				}
				if body.Thinking.Type != tc.want {
					t.Errorf("thinking = %q, want %q", body.Thinking.Type, tc.want)
				}
				fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"content":"THE SUMMARY"}}]}`)
			}))
			defer srv.Close()

			if _, err := NewClient(srv.URL, "k", tc.model).Summarize(context.Background(), "text"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestManagerCompactsThePrefix(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(&calls, 1)
			fmt.Fprint(w, `{"choices":[{"message":{"content":"THE SUMMARY"}}]}`)
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
		}
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	out, err := m.Prepare(context.Background(), "s1", body("sys", "a", "b", "c", "d"), true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "THE SUMMARY") {
		t.Fatalf("rewrite missing summary: %s", out)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("summarize called %d times, want 1", got)
	}
}

func TestManagerLeavesShortConversationAlone(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chat/completions" {
			atomic.AddInt32(&calls, 1)
		}
		fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 4}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	in := body("sys", "a", "b")
	out, err := m.Prepare(context.Background(), "s1", in, false)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != string(in) {
		t.Fatalf("short conversation rewritten")
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("summarize called %d times, want 0", got)
	}
}

// A moved conversation whose body is only the verbatim tail has no prefix to
// hide: it reports nothing to summarize instead of failing, so the caller can
// forward it. The old behavior (an unchanged body and no error) made the hub
// refuse a session a client-side compaction had just shortened, forever.
func TestManagerShortMovedConversationHasNothingToSummarize(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chat/completions" {
			atomic.AddInt32(&calls, 1)
		}
		fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 4}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	out, err := m.Prepare(context.Background(), "s1", body("sys", "a", "b"), true)
	if !errors.Is(err, ErrNothingToSummarize) {
		t.Fatalf("err = %v, want ErrNothingToSummarize", err)
	}
	if out != nil {
		t.Fatalf("body = %s, want none", out)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("summarize called %d times, want 0", got)
	}
}

// A cached summary is applied before the "too short to summarize" check: a
// client that resends a shorter body whose prefix is on record still gets the
// summary, never the raw prefix.
func TestManagerReusesSummaryForShortMovedBody(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(&calls, 1)
			fmt.Fprint(w, `{"choices":[{"message":{"content":"THE SUMMARY"}}]}`)
		}
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 4}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	if _, err := m.Prepare(context.Background(), "s1", body("a", "b", "c", "d", "e", "f"), true); err != nil {
		t.Fatal(err)
	}
	// The same first two messages, now inside the KeepRecent window.
	out, err := m.Prepare(context.Background(), "s1", body("a", "b", "x", "y"), true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "THE SUMMARY") {
		t.Fatalf("short body lost the cached summary: %s", out)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("summarize called %d times, want 1", got)
	}
}

// A cut that lands inside the leading system messages leaves nothing to
// replace, so a moved body reports the same thing.
func TestManagerUncuttableMovedConversationHasNothingToSummarize(t *testing.T) {
	raw, _ := json.Marshal(map[string]any{
		"model": "m",
		"messages": []map[string]any{
			{"role": "system", "content": "you are a bot"},
			{"role": "user", "content": "one"},
			{"role": "assistant", "content": "two"},
			{"role": "user", "content": "three"},
		},
	})
	// Cut would be 4-3 = 1, inside the leading system message.
	m := NewManager(Config{KeepRecent: 3}, nil, nil)
	out, err := m.Prepare(context.Background(), "s1", raw, true)
	if !errors.Is(err, ErrNothingToSummarize) {
		t.Fatalf("err = %v, want ErrNothingToSummarize", err)
	}
	if out != nil {
		t.Fatalf("body = %s, want none", out)
	}
}

func TestManagerRefusesWhenQuotaIsLow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":10}]}`)
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	if _, err := m.Prepare(context.Background(), "s1", body("a", "b", "c", "d"), true); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
}

func TestSummarizeFallsBackToReasoningContent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"content":"","reasoning_content":"THE SUMMARY"}}]}`)
	}))
	defer srv.Close()

	got, err := NewClient(srv.URL, "k", "m").Summarize(context.Background(), "text")
	if err != nil {
		t.Fatal(err)
	}
	if got != "THE SUMMARY" {
		t.Fatalf("got %q, want the reasoning fallback", got)
	}
}

func TestLongTextIsSplit(t *testing.T) {
	parts := splitEven(strings.Repeat("x", 1000), 100) // 100 tokens = 400 chars
	if len(parts) < 3 {
		t.Fatalf("split into %d parts", len(parts))
	}
	var total int
	for _, p := range parts {
		total += len(p)
	}
	if total != 1000 {
		t.Fatalf("lost %d chars", 1000-total)
	}
}

func TestParseRejectsMalformed(t *testing.T) {
	for _, in := range []string{`{`, `{"model":"m"}`, `{"messages":"nope"}`} {
		if _, err := Parse([]byte(in)); !errors.Is(err, ErrBadRequest) {
			t.Fatalf("Parse(%q) = %v, want ErrBadRequest", in, err)
		}
	}
}

func TestManagerReusesSummaryAcrossTurns(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(&calls, 1)
			fmt.Fprint(w, `{"choices":[{"message":{"content":"THE SUMMARY"}}]}`)
		}
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	first := body("a", "b", "c", "d", "e", "f")
	if _, err := m.Prepare(context.Background(), "s1", first, true); err != nil {
		t.Fatal(err)
	}

	// The next turn resends the same history plus one exchange.
	second := body("a", "b", "c", "d", "e", "f", "g", "h")
	out, err := m.Prepare(context.Background(), "s1", second, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "THE SUMMARY") {
		t.Fatalf("reused body missing summary: %s", out)
	}
	if !strings.Contains(string(out), `"h"`) {
		t.Fatalf("new turn missing from reused body: %s", out)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("summarize called %d times, want 1", got)
	}
}

func TestManagerRecompactsWhenPrefixChanges(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(&calls, 1)
			fmt.Fprint(w, `{"choices":[{"message":{"content":"THE SUMMARY"}}]}`)
		}
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	if _, err := m.Prepare(context.Background(), "s1", body("a", "b", "c", "d", "e", "f"), true); err != nil {
		t.Fatal(err)
	}
	// A client-side compaction hands over a different, shorter prefix.
	if _, err := m.Prepare(context.Background(), "s1", body("x", "y", "z", "p", "q", "r"), true); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("summarize called %d times, want 2", got)
	}
}

func TestManagerEvictsOldestSummary(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(&calls, 1)
			fmt.Fprint(w, `{"choices":[{"message":{"content":"THE SUMMARY"}}]}`)
		}
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2, CacheSize: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	msg := body("a", "b", "c", "d", "e", "f")
	for _, s := range []string{"s1", "s2", "s3"} {
		if _, err := m.Prepare(context.Background(), s, msg, true); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(m.cached); got != 2 {
		t.Fatalf("cache holds %d entries, want 2", got)
	}
	// s1 was the oldest, so it has to be summarized again.
	if _, err := m.Prepare(context.Background(), "s1", msg, true); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&calls); got != 4 {
		t.Fatalf("summarize called %d times, want 4", got)
	}
	if got := len(m.cached); got != 2 {
		t.Fatalf("cache grew to %d entries after eviction", got)
	}
}

func TestManagerKeepsRewritingAfterTheMove(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(&calls, 1)
			fmt.Fprint(w, `{"choices":[{"message":{"content":"THE SUMMARY"}}]}`)
		}
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	if _, err := m.Prepare(context.Background(), "s1", body("a", "b", "c", "d", "e", "f"), true); err != nil {
		t.Fatal(err)
	}
	// Later turns carry no move marker, but the session already moved here.
	out, err := m.Prepare(context.Background(), "s1", body("a", "b", "c", "d", "e", "f", "g", "h"), false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "THE SUMMARY") {
		t.Fatalf("later turn lost the summary: %s", out)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("summarize called %d times, want 1", got)
	}
}

func TestManagerKeepsSummariesForEachConversation(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(&calls, 1)
			fmt.Fprint(w, `{"choices":[{"message":{"content":"THE SUMMARY"}}]}`)
		}
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	parent := body("p1", "p2", "p3", "p4", "p5", "p6")
	child := body("c1", "c2", "c3", "c4")
	if _, err := m.Prepare(context.Background(), "ses_parent", parent, true); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Prepare(context.Background(), "ses_child", child, true); err != nil {
		t.Fatal(err)
	}

	// The child summary must not evict the parent's.
	out, err := m.Prepare(context.Background(), "ses_parent", body("p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8"), false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "THE SUMMARY") {
		t.Fatalf("parent summary was lost: %s", out)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("summarize called %d times, want 2", got)
	}
}

func TestManagerKeepsOldPrefixAfterCompaction(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(&calls, 1)
			fmt.Fprint(w, `{"choices":[{"message":{"content":"THE SUMMARY"}}]}`)
		}
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	oldPrefix := body("a", "b", "c", "d", "e", "f")
	if _, err := m.Prepare(context.Background(), "s1", oldPrefix, true); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Prepare(context.Background(), "s1", body("x", "y", "z", "p", "q", "r"), true); err != nil {
		t.Fatal(err)
	}
	// A compaction replaced the prefix; the old summary must still be reusable
	// if the client returns to it.
	out, err := m.Prepare(context.Background(), "s1", body("a", "b", "c", "d", "e", "f", "g", "h"), false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "THE SUMMARY") {
		t.Fatalf("old prefix summary was lost: %s", out)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("summarize called %d times, want 2", got)
	}
}

func TestManagerSummarizesOnceUnderConcurrency(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token_plan/remains":
			fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
		case "/chat/completions":
			atomic.AddInt32(&calls, 1)
			time.Sleep(20 * time.Millisecond)
			fmt.Fprint(w, `{"choices":[{"message":{"content":"THE SUMMARY"}}]}`)
		}
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	in := body("a", "b", "c", "d", "e", "f")

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.Prepare(context.Background(), "s1", in, true); err != nil {
				t.Errorf("prepare: %v", err)
			}
		}()
	}
	wg.Wait()

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("summarize called %d times, want 1", got)
	}
}

func TestManagerLeavesUnmovedSessionAlone(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chat/completions" {
			atomic.AddInt32(&calls, 1)
		}
		fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":90}]}`)
	}))
	defer srv.Close()

	m := testManager(Config{KeepRecent: 2}, NewClient(srv.URL, "k", "m"), 0.2, 1_000_000)
	in := body("a", "b", "c", "d", "e", "f")
	out, err := m.Prepare(context.Background(), "s1", in, false)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != string(in) {
		t.Fatalf("unmoved session was rewritten: %s", out)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("summarize called %d times, want 0", got)
	}
}

// testManager builds a one-provider chain, the shape most tests need.
func testManager(cfg Config, c *Client, floor float64, maxInput int) *Manager {
	return NewManager(cfg, []Provider{{
		Name:           "p1",
		Client:         c,
		QuotaFloor:     floor,
		MaxInputTokens: maxInput,
	}}, nil)
}
