package compact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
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

func TestManagerKeepsPrefixOnTheSameAccount(t *testing.T) {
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

	m := NewManager(Config{QuotaFloor: 0.2, KeepRecent: 2, MaxInputTokens: 1_000_000}, NewClient(srv.URL, "k", "m"))
	ctx := context.Background()
	in := body("sys", "a", "b", "c", "d")

	for i, name := range []string{"first sighting", "same account"} {
		got, err := m.Prepare(ctx, "s1", "acct-a", in)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(in) {
			t.Fatalf("%s rewrote the body", name)
		}
		if i == 0 {
			if owner, ok := m.Owner("s1"); !ok || owner != "acct-a" {
				t.Fatalf("owner = %q, %v", owner, ok)
			}
		}
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("summarize called %d times, want 0", got)
	}
}

func TestManagerCompactsOnAccountMove(t *testing.T) {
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

	m := NewManager(Config{QuotaFloor: 0.2, KeepRecent: 2, MaxInputTokens: 1_000_000}, NewClient(srv.URL, "k", "m"))
	ctx := context.Background()

	if _, err := m.Prepare(ctx, "s1", "acct-a", body("sys", "a", "b", "c", "d")); err != nil {
		t.Fatal(err)
	}
	moved, err := m.Prepare(ctx, "s1", "acct-b", body("sys", "a", "b", "c", "d", "e"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(moved), "THE SUMMARY") {
		t.Fatalf("move missing summary: %s", moved)
	}
	if owner, _ := m.Owner("s1"); owner != "acct-b" {
		t.Fatalf("owner = %q, want acct-b", owner)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("summarize called %d times, want 1", got)
	}

	// Back on the new account, the prefix still stands.
	same, err := m.Prepare(ctx, "s1", "acct-b", body("sys", "a", "b", "c", "d", "e", "f"))
	if err != nil {
		t.Fatal(err)
	}
	if string(same) == "" || atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("same-account turn summarized again")
	}
}

func TestManagerRefusesWhenQuotaIsLow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":10}]}`)
	}))
	defer srv.Close()

	m := NewManager(Config{QuotaFloor: 0.2, KeepRecent: 2}, NewClient(srv.URL, "k", "m"))
	ctx := context.Background()
	if _, err := m.Prepare(ctx, "s1", "acct-a", body("a", "b", "c", "d")); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Prepare(ctx, "s1", "acct-b", body("a", "b", "c", "d")); err != ErrQuota {
		t.Fatalf("err = %v, want ErrQuota", err)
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
